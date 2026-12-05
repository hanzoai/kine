package quasar

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// zapHandler handles an inbound ZAP peer request frame and returns a response frame.
type zapHandler func(req zapFrame) zapFrame

// zapTransport implements pure-TCP native ZAP binary framed RPC between Quasar
// cluster peers — zero gRPC, zero protobuf.
type zapTransport struct {
	listenAddr string
	serverTLS  *tls.Config
	clientTLS  *tls.Config
	rpcTimeout time.Duration
	handler    zapHandler

	ln        net.Listener
	closeCh   chan struct{}
	closeOnce sync.Once
	wg        sync.WaitGroup

	connMu      sync.Mutex
	activeConns map[net.Conn]struct{}

	poolMu sync.Mutex
	pools  map[string]*peerConnPool
	reqSeq atomic.Uint32
}

const (
	peerPoolSize      = 32
	maxPoolIdle       = 20 * time.Second
	serverIdleTimeout = 60 * time.Second
)

type pooledConn struct {
	conn     net.Conn
	br       *bufio.Reader
	lastUsed time.Time
}

type peerConnPool struct {
	addr string
	idle chan *pooledConn
}

func newZAPTransport(listenAddr string, serverTLS, clientTLS *tls.Config, rpcTimeout time.Duration, handler zapHandler) (*zapTransport, error) {
	t := &zapTransport{
		listenAddr:  listenAddr,
		serverTLS:   serverTLS,
		clientTLS:   clientTLS,
		rpcTimeout:  rpcTimeout,
		handler:     handler,
		closeCh:     make(chan struct{}),
		activeConns: make(map[net.Conn]struct{}),
		pools:       make(map[string]*peerConnPool),
	}

	if listenAddr != "" {
		ln, err := net.Listen("tcp", listenAddr)
		if err != nil {
			return nil, fmt.Errorf("quasar zap listen %s: %w", listenAddr, err)
		}
		if serverTLS != nil {
			ln = tls.NewListener(ln, serverTLS)
		}
		t.ln = ln
		t.wg.Add(1)
		go t.acceptLoop()
	}

	return t, nil
}

// Addr returns the bound listener address, or "" if not listening.
func (t *zapTransport) Addr() string {
	if t.ln == nil {
		return ""
	}
	return t.ln.Addr().String()
}

func (t *zapTransport) acceptLoop() {
	defer t.wg.Done()
	for {
		conn, err := t.ln.Accept()
		if err != nil {
			select {
			case <-t.closeCh:
				return
			default:
				if ne, ok := err.(net.Error); ok && ne.Temporary() {
					time.Sleep(10 * time.Millisecond)
					continue
				}
				return
			}
		}
		t.trackConn(conn)
		t.wg.Add(1)
		go t.serveConn(conn)
	}
}

func (t *zapTransport) trackConn(c net.Conn) {
	t.connMu.Lock()
	t.activeConns[c] = struct{}{}
	t.connMu.Unlock()
}

func (t *zapTransport) untrackConn(c net.Conn) {
	t.connMu.Lock()
	delete(t.activeConns, c)
	t.connMu.Unlock()
}

func (t *zapTransport) serveConn(conn net.Conn) {
	defer t.wg.Done()
	defer t.untrackConn(conn)
	defer conn.Close()

	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}

	br := bufio.NewReaderSize(conn, 64*1024)
	for {
		// Idle timeout so abandoned sockets clean up automatically.
		_ = conn.SetReadDeadline(time.Now().Add(serverIdleTimeout))
		req, _, err := readFrame(br)
		if err != nil {
			return
		}
		resp := t.handler(req)
		resp.ReqID = req.ReqID

		_ = conn.SetWriteDeadline(time.Now().Add(t.rpcTimeout))
		if _, err := writeFrame(conn, resp); err != nil {
			return
		}
	}
}

func (t *zapTransport) getPool(addr string) *peerConnPool {
	t.poolMu.Lock()
	defer t.poolMu.Unlock()
	p, ok := t.pools[addr]
	if !ok {
		p = &peerConnPool{
			addr: addr,
			idle: make(chan *pooledConn, peerPoolSize),
		}
		t.pools[addr] = p
	}
	return p
}

func (t *zapTransport) dial(ctx context.Context, addr string) (net.Conn, error) {
	d := &net.Dialer{Timeout: t.rpcTimeout}
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if tc, ok := conn.(*net.TCPConn); ok {
		_ = tc.SetNoDelay(true)
	}
	if t.clientTLS != nil {
		tlsConn := tls.Client(conn, t.clientTLS)
		if err := tlsConn.HandshakeContext(ctx); err != nil {
			_ = conn.Close()
			return nil, err
		}
		return tlsConn, nil
	}
	return conn, nil
}

// Call sends a ZAP request frame to addr and waits for the matching response frame.
// Reuses pooled TCP connections and transparently redials once if a pooled socket went stale.
func (t *zapTransport) Call(ctx context.Context, addr string, msgType uint8, payload []byte) (zapFrame, error) {
	select {
	case <-t.closeCh:
		return zapFrame{}, errors.New("quasar zap: transport closed")
	default:
	}

	if err := ctx.Err(); err != nil {
		return zapFrame{}, err
	}

	deadline, hasDeadline := ctx.Deadline()
	if !hasDeadline {
		deadline = time.Now().Add(t.rpcTimeout)
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, deadline)
		defer cancel()
	}

	reqID := t.reqSeq.Add(1)
	req := zapFrame{
		Type:    msgType,
		ReqID:   reqID,
		Payload: payload,
	}

	pool := t.getPool(addr)
	for attempt := 0; attempt < 2; attempt++ {
		if err := ctx.Err(); err != nil {
			return zapFrame{}, err
		}

		var pc *pooledConn
		var fromPool bool
		for pc == nil {
			select {
			case cand := <-pool.idle:
				if time.Since(cand.lastUsed) > maxPoolIdle {
					_ = cand.conn.Close()
					continue
				}
				pc = cand
				fromPool = true
			default:
				goto dialFresh
			}
		}
	dialFresh:
		if pc == nil {
			conn, err := t.dial(ctx, addr)
			if err != nil {
				return zapFrame{}, err
			}
			pc = &pooledConn{
				conn: conn,
				br:   bufio.NewReaderSize(conn, 64*1024),
			}
		}

		_ = pc.conn.SetDeadline(deadline)
		if _, err := writeFrame(pc.conn, req); err != nil {
			_ = pc.conn.Close()
			if fromPool && attempt == 0 && ctx.Err() == nil {
				continue
			}
			return zapFrame{}, err
		}

		resp, _, err := readFrame(pc.br)
		if err != nil {
			_ = pc.conn.Close()
			if fromPool && attempt == 0 && ctx.Err() == nil {
				continue
			}
			return zapFrame{}, err
		}

		if resp.ReqID != reqID {
			_ = pc.conn.Close()
			return zapFrame{}, fmt.Errorf("quasar zap: mismatched reqID want=%d got=%d", reqID, resp.ReqID)
		}

		_ = pc.conn.SetDeadline(time.Time{})
		pc.lastUsed = time.Now()

		// Return healthy socket to idle pool (or close if pool is full or closing).
		select {
		case <-t.closeCh:
			_ = pc.conn.Close()
		default:
			select {
			case pool.idle <- pc:
			default:
				_ = pc.conn.Close()
			}
		}
		return resp, nil
	}

	return zapFrame{}, errors.New("quasar zap: call failed after retry")
}

// Close shuts down the listener, active connections, and client connection pools.
func (t *zapTransport) Close() error {
	t.closeOnce.Do(func() {
		close(t.closeCh)
		if t.ln != nil {
			_ = t.ln.Close()
		}
		t.connMu.Lock()
		for c := range t.activeConns {
			_ = c.Close()
		}
		t.connMu.Unlock()

		t.poolMu.Lock()
		for _, p := range t.pools {
			for {
				select {
				case pc := <-p.idle:
					_ = pc.conn.Close()
				default:
					goto nextPool
				}
			}
		nextPool:
		}
		t.poolMu.Unlock()
	})
	t.wg.Wait()
	return nil
}
