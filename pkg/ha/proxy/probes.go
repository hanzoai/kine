package proxy

import (
	"bufio"
	"context"
	"fmt"
	"io"
	"net"
	"strconv"
	"strings"
	"time"
)

const (
	defaultPGProbeTimeout   = 1500 * time.Millisecond
	defaultKVProbeTimeout   = 1000 * time.Millisecond
	defaultHTTPProbeTimeout = 1500 * time.Millisecond
	defaultTCPProbeTimeout  = 1200 * time.Millisecond
)

func dialTCPContext(ctx context.Context, addr string, timeout time.Duration) (net.Conn, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	d := net.Dialer{Timeout: timeout}
	return d.DialContext(ctx, "tcp", addr)
}

// checkPG sends a real 8-byte PostgreSQL SSLRequest and requires a 1-byte server
// reply ('N' or 'S'), proving the PostgreSQL postmaster userspace process is live
// and accepting connections rather than wedged on a hung TCP accept queue.
func checkPG(addr string) bool {
	return checkPGWithTimeout(addr, defaultPGProbeTimeout)
}

func checkPGContext(ctx context.Context, addr string) bool {
	return checkPGContextWithTimeout(ctx, addr, defaultPGProbeTimeout)
}

func checkPGWithTimeout(addr string, timeout time.Duration) bool {
	return checkPGContextWithTimeout(context.Background(), addr, timeout)
}

func checkPGContextWithTimeout(ctx context.Context, addr string, timeout time.Duration) bool {
	c, err := dialTCPContext(ctx, addr, timeout)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(timeout))
	// PostgreSQL SSLRequest: length=8, code=80877103 (0x04d2162f).
	sslReq := []byte{0x00, 0x00, 0x00, 0x08, 0x04, 0xd2, 0x16, 0x2f}
	if _, err := c.Write(sslReq); err != nil {
		return false
	}
	var resp [1]byte
	n, err := io.ReadFull(c, resp[:])
	return err == nil && n == 1 && (resp[0] == 'N' || resp[0] == 'S')
}

// checkKV sends a RESP PING to a Hanzo KV (hanzoai/kv) instance and requires +PONG.
func checkKV(addr string) bool {
	return checkKVWithTimeout(addr, defaultKVProbeTimeout)
}

func checkKVContext(ctx context.Context, addr string) bool {
	return checkKVContextWithTimeout(ctx, addr, defaultKVProbeTimeout)
}

func checkKVWithTimeout(addr string, timeout time.Duration) bool {
	return checkKVContextWithTimeout(context.Background(), addr, timeout)
}

func checkKVContextWithTimeout(ctx context.Context, addr string, timeout time.Duration) bool {
	c, err := dialTCPContext(ctx, addr, timeout)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(timeout))
	if _, err := c.Write([]byte("*1\r\n$4\r\nPING\r\n")); err != nil {
		return false
	}
	buf := make([]byte, 32)
	n, err := c.Read(buf)
	return err == nil && n > 0 && strings.Contains(string(buf[:n]), "+PONG")
}

// querySentinelOne queries a single Hanzo KV Sentinel node for the active master
// address of the named replica group.
func querySentinelOne(sentinelAddr, masterName string) string {
	return querySentinelOneContext(context.Background(), sentinelAddr, masterName)
}

func querySentinelOneContext(ctx context.Context, sentinelAddr, masterName string) string {
	cmd := fmt.Sprintf("*3\r\n$8\r\nSENTINEL\r\n$23\r\nget-master-addr-by-name\r\n$%d\r\n%s\r\n", len(masterName), masterName)
	c, err := dialTCPContext(ctx, sentinelAddr, defaultKVProbeTimeout)
	if err != nil {
		return ""
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(defaultKVProbeTimeout))
	if _, err := c.Write([]byte(cmd)); err != nil {
		return ""
	}
	r := bufio.NewReader(c)
	line, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "*2") {
		return ""
	}
	if _, err := r.ReadString('\n'); err != nil {
		return ""
	}
	host, err := r.ReadString('\n')
	if err != nil {
		return ""
	}
	if _, err := r.ReadString('\n'); err != nil {
		return ""
	}
	port, err := r.ReadString('\n')
	if err != nil {
		return ""
	}
	h := strings.TrimSpace(host)
	p := strings.TrimSpace(port)
	if h != "" && p != "" {
		return net.JoinHostPort(h, p)
	}
	return ""
}

// querySentinelMaster queries all configured Hanzo KV Sentinels concurrently,
// validates reported masters with RESP PING -> +PONG, and returns the
// quorum-agreed healthy master (or the first verified healthy master if only one
// Sentinel is reachable).
func querySentinelMaster(sentinels []string, masterName string) string {
	return querySentinelMasterWith(sentinels, masterName, querySentinelOne, checkKV)
}

func querySentinelMasterContext(ctx context.Context, sentinels []string, masterName string) string {
	return querySentinelMasterWith(
		sentinels,
		masterName,
		func(addr, name string) string { return querySentinelOneContext(ctx, addr, name) },
		func(addr string) bool { return checkKVContext(ctx, addr) },
	)
}

func querySentinelMasterWith(
	sentinels []string,
	masterName string,
	queryFn func(sentinelAddr, name string) string,
	pingFn func(addr string) bool,
) string {
	clean := make([]string, 0, len(sentinels))
	for _, s := range sentinels {
		s = strings.TrimSpace(s)
		if s != "" {
			clean = append(clean, s)
		}
	}
	if len(clean) == 0 {
		return ""
	}

	ch := make(chan string, len(clean))
	for _, s := range clean {
		s := s
		go func() {
			ch <- queryFn(s, masterName)
		}()
	}

	votes := make(map[string]int, len(clean))
	order := make([]string, 0, len(clean))
	for range clean {
		if m := <-ch; m != "" {
			if votes[m] == 0 {
				order = append(order, m)
			}
			votes[m]++
		}
	}

	quorum := len(clean)/2 + 1
	// Prefer a master with Sentinel majority agreement that passes PING -> +PONG.
	for _, m := range order {
		if votes[m] >= quorum && pingFn(m) {
			return m
		}
	}
	// Fallback: any Sentinel-reported master that passes PING -> +PONG.
	for _, m := range order {
		if pingFn(m) {
			return m
		}
	}
	return ""
}

// checkHTTP sends a lightweight HTTP HEAD / request and requires a valid HTTP
// status line with status code < 500 (so 2xx/3xx/4xx such as S3 403/405 or AI
// gateway 404 pass, while 500/502/503 bad gateways and hung sockets fail).
func checkHTTP(addr string) bool {
	return checkHTTPWithTimeout(addr, defaultHTTPProbeTimeout)
}

func checkHTTPContext(ctx context.Context, addr string) bool {
	return checkHTTPContextWithTimeout(ctx, addr, defaultHTTPProbeTimeout)
}

func checkHTTPWithTimeout(addr string, timeout time.Duration) bool {
	return checkHTTPContextWithTimeout(context.Background(), addr, timeout)
}

func checkHTTPContextWithTimeout(ctx context.Context, addr string, timeout time.Duration) bool {
	c, err := dialTCPContext(ctx, addr, timeout)
	if err != nil {
		return false
	}
	defer c.Close()
	_ = c.SetDeadline(time.Now().Add(timeout))
	if _, err := c.Write([]byte("HEAD / HTTP/1.0\r\nHost: localhost\r\n\r\n")); err != nil {
		return false
	}
	r := bufio.NewReader(c)
	line, err := r.ReadString('\n')
	if err != nil || !strings.HasPrefix(line, "HTTP/") {
		return false
	}
	fields := strings.Fields(line)
	if len(fields) < 2 {
		return false
	}
	code, err := strconv.Atoi(fields[1])
	return err == nil && code >= 100 && code < 500
}

func checkTCP(addr string) bool {
	return checkTCPContext(context.Background(), addr)
}

func checkTCPContext(ctx context.Context, addr string) bool {
	c, err := dialTCPContext(ctx, addr, defaultTCPProbeTimeout)
	if err != nil {
		return false
	}
	_ = c.Close()
	return true
}

// pickReadReplica selects the local node's PG18 instance first (127.0.0.1:5432),
// falling back to any healthy PG18 node across the ordered cluster peer list.
func pickReadReplica(localAddr string, peerIPs []string, probe func(string) bool) string {
	if localAddr != "" && probe(localAddr) {
		return localAddr
	}
	for _, ip := range peerIPs {
		ip = strings.TrimSpace(ip)
		if ip == "" {
			continue
		}
		candidate := net.JoinHostPort(ip, "5432")
		if probe(candidate) {
			return candidate
		}
	}
	return ""
}

// pickFirstHealthy returns the first address in addrs for which probe returns true.
func pickFirstHealthy(addrs []string, probe func(string) bool) string {
	for _, a := range addrs {
		a = strings.TrimSpace(a)
		if a != "" && probe(a) {
			return a
		}
	}
	return ""
}
