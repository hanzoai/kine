package proxy

import (
	"context"
	"fmt"
	"io"
	"log"
	"net"
	"sync"
	"sync/atomic"
	"time"
)

// tcpForwarder is a lightweight L4 TCP failover proxy.
//
// Architectural note: hanzo-ha-proxy is the Step 1-2 kine-backed local failover
// proxy; L4 TCP routing is scheduled to consolidate into hanzo-ingress in Step 3.
type tcpForwarder struct {
	name    string
	listen  string
	current atomic.Value // string "host:port"
	bound   atomic.Value // string actual bound "host:port"
	active  atomic.Bool

	mu     sync.Mutex
	conns  map[net.Conn]struct{}
	connWG sync.WaitGroup
}

func newForwarder(name, listen, initial string) *tcpForwarder {
	f := &tcpForwarder{
		name:   name,
		listen: listen,
		conns:  make(map[net.Conn]struct{}),
	}
	f.current.Store(initial)
	f.bound.Store(listen)
	return f
}

func (f *tcpForwarder) target() string {
	t, _ := f.current.Load().(string)
	return t
}

func (f *tcpForwarder) listenAddr() string {
	a, _ := f.bound.Load().(string)
	return a
}

func (f *tcpForwarder) status() ListenerStatus {
	return ListenerStatus{
		Name:   f.name,
		Listen: f.listenAddr(),
		Target: f.target(),
		Active: f.active.Load(),
	}
}

func (f *tcpForwarder) setTarget(target string) {
	old, _ := f.current.Load().(string)
	if target == "" || target == old {
		return
	}
	f.current.Store(target)
	log.Printf("[%s] target switched: %s -> %s", f.name, old, target)
	f.closeAllConns()
}

func (f *tcpForwarder) closeAllConns() {
	f.mu.Lock()
	for c := range f.conns {
		_ = c.Close()
	}
	f.mu.Unlock()
}

func (f *tcpForwarder) bind() (net.Listener, error) {
	ln, err := net.Listen("tcp", f.listen)
	if err != nil {
		return nil, fmt.Errorf("%s listen %s: %w", f.name, f.listen, err)
	}
	f.bound.Store(ln.Addr().String())
	f.active.Store(true)
	return ln, nil
}

// serveWithRetry retries binding on transient address-in-use (e.g., when a host
// has a wide ip_local_port_range=1024..65535 and an ephemeral client socket
// briefly occupies a loopback port) without ever bringing down core listeners.
func (f *tcpForwarder) serveWithRetry(ctx context.Context, retryInterval time.Duration) {
	for {
		ln, err := f.bind()
		if err == nil {
			_ = f.serveListener(ctx, ln)
			return
		}
		log.Printf("[%s] listen %s failed (%v); retrying in %s", f.name, f.listen, err, retryInterval)
		timer := time.NewTimer(retryInterval)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
	}
}

func (f *tcpForwarder) serveListener(ctx context.Context, ln net.Listener) error {
	f.bound.Store(ln.Addr().String())
	f.active.Store(true)
	defer func() {
		f.active.Store(false)
		_ = ln.Close()
		f.closeAllConns()
		f.connWG.Wait()
	}()

	stopped := make(chan struct{})
	watcherDone := make(chan struct{})
	go func() {
		defer close(watcherDone)
		select {
		case <-ctx.Done():
			_ = ln.Close()
		case <-stopped:
		}
	}()
	defer func() {
		close(stopped)
		<-watcherDone
	}()

	log.Printf("[%s] listening on %s (initial target %s)", f.name, f.listenAddr(), f.target())
	for {
		c, err := ln.Accept()
		if err != nil {
			select {
			case <-ctx.Done():
				return nil
			default:
				continue
			}
		}
		f.connWG.Add(1)
		go func(conn net.Conn) {
			defer f.connWG.Done()
			f.handle(ctx, conn)
		}(c)
	}
}

func (f *tcpForwarder) handle(ctx context.Context, client net.Conn) {
	target := f.target()
	if target == "" {
		_ = client.Close()
		return
	}
	backend, err := dialTCPContext(ctx, target, 2*time.Second)
	if err != nil {
		_ = client.Close()
		return
	}
	f.mu.Lock()
	if ctx.Err() != nil {
		f.mu.Unlock()
		_ = client.Close()
		_ = backend.Close()
		return
	}
	f.conns[client] = struct{}{}
	f.conns[backend] = struct{}{}
	f.mu.Unlock()

	defer func() {
		f.mu.Lock()
		delete(f.conns, client)
		delete(f.conns, backend)
		f.mu.Unlock()
	}()

	done := make(chan struct{}, 2)
	go func() { _, _ = io.Copy(backend, client); done <- struct{}{} }()
	go func() { _, _ = io.Copy(client, backend); done <- struct{}{} }()

	completed := 0
	select {
	case <-done:
		completed = 1
	case <-ctx.Done():
	}
	_ = client.Close()
	_ = backend.Close()
	// Wait for both copy goroutines to finish so no goroutines leak after Stop.
	for completed < 2 {
		<-done
		completed++
	}
}
