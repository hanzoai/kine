package proxy

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// memKineStore simulates hanzo-kine's atomic ModRevision CAS semantics across a
// 3-node 2/3 CFT quorum, with fault-injection controls for outages and stale reads.
type memKineStore struct {
	mu          sync.Mutex
	rev         int64
	records     map[string]LeaseRecord
	unavailable bool
	staleRead   *LeaseRecord
}

func newMemKineStore() *memKineStore {
	return &memKineStore{records: make(map[string]LeaseRecord)}
}

func (m *memKineStore) setUnavailable(down bool) {
	m.mu.Lock()
	m.unavailable = down
	m.mu.Unlock()
}

func (m *memKineStore) setStaleRead(rec *LeaseRecord) {
	m.mu.Lock()
	m.staleRead = rec
	m.mu.Unlock()
}

func (m *memKineStore) Get(_ context.Context, key string) (LeaseRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.unavailable {
		return LeaseRecord{}, errors.New("kine quorum unavailable")
	}
	if m.staleRead != nil {
		return *m.staleRead, nil
	}
	rec, ok := m.records[key]
	if !ok {
		return LeaseRecord{Exists: false}, nil
	}
	return rec, nil
}

func (m *memKineStore) Create(_ context.Context, key string, lease WriterLease) (bool, LeaseRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.unavailable {
		return false, LeaseRecord{}, errors.New("kine quorum unavailable")
	}
	if cur, exists := m.records[key]; exists {
		return false, cur, nil
	}
	m.rev++
	rec := LeaseRecord{Lease: lease, ModRev: m.rev, Exists: true}
	m.records[key] = rec
	return true, rec, nil
}

func (m *memKineStore) CompareAndSwap(_ context.Context, key string, expectedModRev int64, next WriterLease) (bool, LeaseRecord, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.unavailable {
		return false, LeaseRecord{}, errors.New("kine quorum unavailable")
	}
	cur, exists := m.records[key]
	if !exists || cur.ModRev != expectedModRev {
		return false, cur, nil
	}
	m.rev++
	rec := LeaseRecord{Lease: next, ModRev: m.rev, Exists: true}
	m.records[key] = rec
	return true, rec, nil
}

var testPeers = []NodePeer{
	{Name: "evo", IP: "10.0.0.57"},
	{Name: "dgx", IP: "10.0.0.19"},
	{Name: "van", IP: "10.0.0.235"},
}

func TestElectorBootstrapPrefersEvoAndPinsAfterReboot(t *testing.T) {
	store := newMemKineStore()
	now := time.Date(2026, 12, 9, 21, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	healthy := map[string]bool{
		"10.0.0.57:5432":  true,
		"10.0.0.19:5432":  true,
		"10.0.0.235:5432": true,
	}
	var healthMu sync.RWMutex
	probe := func(addr string) bool {
		healthMu.RLock()
		defer healthMu.RUnlock()
		return healthy[addr]
	}

	makeElector := func(name, ip string) *WriterElector {
		return NewWriterElector(ElectorConfig{
			Store:          store,
			SelfNode:       name,
			SelfIP:         ip,
			PreferredNode:  "evo",
			Peers:          testPeers,
			LeaseTTL:       15 * time.Second,
			RenewInterval:  4 * time.Second,
			TakeoverJitter: 0,
			ProbePG:        probe,
			Now:            clock,
		})
	}

	evo := makeElector("evo", "10.0.0.57")
	dgx := makeElector("dgx", "10.0.0.19")
	van := makeElector("van", "10.0.0.235")

	// 1. Bootstrap prefers evo at epoch 1.
	decEvo := evo.Reconcile(context.Background())
	if decEvo.Node != "evo" || decEvo.IP != "10.0.0.57" || decEvo.Epoch != 1 {
		t.Fatalf("expected evo epoch=1 on bootstrap, got %+v", decEvo)
	}
	decDgx := dgx.Reconcile(context.Background())
	decVan := van.Reconcile(context.Background())
	if decDgx.Node != "evo" || decVan.Node != "evo" {
		t.Fatalf("expected dgx and van pinned to evo, got dgx=%+v van=%+v", decDgx, decVan)
	}

	// 2. Simulate evo crash (PG unhealthy & stops renewing). Before 15s TTL expires,
	// dgx MUST remain pinned to evo (no premature split-brain preemption).
	healthMu.Lock()
	healthy["10.0.0.57:5432"] = false
	healthMu.Unlock()
	now = now.Add(10 * time.Second)
	decDgx = dgx.Reconcile(context.Background())
	if decDgx.Node != "evo" || decDgx.Epoch != 1 {
		t.Fatalf("expected active lease to remain pinned before TTL expiry, got %+v", decDgx)
	}

	// 3. Lease expires at +16s -> dgx takes over at epoch=2.
	now = now.Add(6 * time.Second)
	decDgx = dgx.Reconcile(context.Background())
	if decDgx.Node != "dgx" || decDgx.IP != "10.0.0.19" || decDgx.Epoch != 2 || decDgx.Source != "kine-takeover" {
		t.Fatalf("expected dgx takeover at epoch=2, got %+v", decDgx)
	}

	// 4. Rebooted evo comes back online healthy! Evo MUST NOT flip writer back to
	// evo while dgx holds an active lease at epoch=2.
	healthMu.Lock()
	healthy["10.0.0.57:5432"] = true
	healthMu.Unlock()
	now = now.Add(5 * time.Second)
	decEvo = evo.Reconcile(context.Background())
	decDgx = dgx.Reconcile(context.Background())
	decVan = van.Reconcile(context.Background())
	if decEvo.Node != "dgx" || decEvo.Epoch != 2 {
		t.Fatalf("rebooted evo must stay pinned to dgx epoch=2, got %+v", decEvo)
	}
	if decDgx.Node != "dgx" || decVan.Node != "dgx" {
		t.Fatalf("all nodes must stay pinned to dgx epoch=2, got dgx=%+v van=%+v", decDgx, decVan)
	}
}

func TestElectorConcurrentTakeoverSingleWinner(t *testing.T) {
	store := newMemKineStore()
	now := time.Date(2026, 12, 9, 21, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	probe := func(addr string) bool { return addr != "10.0.0.57:5432" }

	// Seed expired evo epoch=1 lease.
	_, _, err := store.Create(context.Background(), defaultWriterLeaseKey, WriterLease{
		Node:      "evo",
		IP:        "10.0.0.57",
		Epoch:     1,
		TTLSec:    15,
		UpdatedAt: now.Add(-20 * time.Second),
		ExpiresAt: now.Add(-5 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}

	dgx := NewWriterElector(ElectorConfig{
		Store: store, SelfNode: "dgx", SelfIP: "10.0.0.19", Peers: testPeers,
		LeaseTTL: 15 * time.Second, TakeoverJitter: 0, ProbePG: probe, Now: clock,
	})
	van := NewWriterElector(ElectorConfig{
		Store: store, SelfNode: "van", SelfIP: "10.0.0.235", Peers: testPeers,
		LeaseTTL: 15 * time.Second, TakeoverJitter: 0, ProbePG: probe, Now: clock,
	})

	var wg sync.WaitGroup
	var d1, d2 ElectorDecision
	wg.Add(2)
	go func() { defer wg.Done(); d1 = dgx.Reconcile(context.Background()) }()
	go func() { defer wg.Done(); d2 = van.Reconcile(context.Background()) }()
	wg.Wait()

	if d1.Node != d2.Node || d1.Epoch != 2 || d2.Epoch != 2 {
		t.Fatalf("concurrent takeover must converge on single epoch=2 winner; got dgx=%+v van=%+v", d1, d2)
	}
	takeovers := 0
	if d1.Source == "kine-takeover" {
		takeovers++
	}
	if d2.Source == "kine-takeover" {
		takeovers++
	}
	if takeovers != 1 {
		t.Fatalf("expected exactly 1 CAS takeover winner, got %d (d1=%+v d2=%+v)", takeovers, d1, d2)
	}
}

func TestElectorStaleWriterFencingAndUnhealthyNoRenew(t *testing.T) {
	store := newMemKineStore()
	now := time.Date(2026, 12, 9, 21, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	evoHealthy := true
	probe := func(addr string) bool {
		if addr == "10.0.0.57:5432" {
			return evoHealthy
		}
		return true
	}

	evo := NewWriterElector(ElectorConfig{
		Store: store, SelfNode: "evo", SelfIP: "10.0.0.57", PreferredNode: "evo",
		Peers: testPeers, LeaseTTL: 15 * time.Second, RenewInterval: 4 * time.Second,
		ProbePG: probe, Now: clock,
	})

	// Bootstrap at epoch=1.
	dec := evo.Reconcile(context.Background())
	if dec.Epoch != 1 || dec.Node != "evo" {
		t.Fatalf("unexpected bootstrap decision: %+v", dec)
	}
	initialExp := dec.ExpiresAt

	// Mark evo unhealthy and advance past renewInterval -> must NOT renew lease!
	evoHealthy = false
	now = now.Add(6 * time.Second)
	evo.Reconcile(context.Background())
	rec, err := store.Get(context.Background(), defaultWriterLeaseKey)
	if err != nil {
		t.Fatal(err)
	}
	if !rec.Lease.ExpiresAt.Equal(initialExp) {
		t.Fatalf("unhealthy writer must not extend lease expiry: got %v want %v", rec.Lease.ExpiresAt, initialExp)
	}

	// Advance store to epoch=3 on dgx so evo observes epoch=3.
	_, _, err = store.CompareAndSwap(context.Background(), defaultWriterLeaseKey, rec.ModRev, WriterLease{
		Node:      "dgx",
		IP:        "10.0.0.19",
		Epoch:     3,
		TTLSec:    15,
		UpdatedAt: now,
		ExpiresAt: now.Add(15 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}
	dec = evo.Reconcile(context.Background())
	if dec.Node != "dgx" || dec.Epoch != 3 {
		t.Fatalf("expected evo to adopt dgx epoch=3, got %+v", dec)
	}

	// Inject stale/regressive epoch=1 read -> elector MUST fence it and keep dgx epoch=3.
	store.setStaleRead(&LeaseRecord{
		Exists: true,
		ModRev: 1,
		Lease: WriterLease{
			Node:      "evo",
			IP:        "10.0.0.57",
			Epoch:     1,
			UpdatedAt: now,
			ExpiresAt: now.Add(15 * time.Second),
		},
	})
	dec = evo.Reconcile(context.Background())
	if dec.Node != "dgx" || dec.Epoch != 3 || dec.Source != "fenced-stale-read" {
		t.Fatalf("stale epoch=1 read must be fenced; got %+v", dec)
	}
}

func TestElectorKineOutageGracefulFallback(t *testing.T) {
	store := newMemKineStore()
	now := time.Date(2026, 12, 9, 21, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	healthy := map[string]bool{
		"10.0.0.57:5432":  true,
		"10.0.0.19:5432":  true,
		"10.0.0.235:5432": true,
	}
	probe := func(addr string) bool { return healthy[addr] }

	dgx := NewWriterElector(ElectorConfig{
		Store: store, SelfNode: "dgx", SelfIP: "10.0.0.19", PreferredNode: "evo",
		Peers: testPeers, LeaseTTL: 15 * time.Second, ProbePG: probe, Now: clock,
	})

	// Bootstrap evo as writer.
	dec := dgx.Reconcile(context.Background())
	if dec.Node != "evo" {
		t.Fatalf("expected evo, got %+v", dec)
	}

	// Kine goes unreachable while evo PG18 is still healthy -> holds evo.
	store.setUnavailable(true)
	dec = dgx.Reconcile(context.Background())
	if dec.Node != "evo" || dec.Source != "fallback-held" || !dec.KineDegraded {
		t.Fatalf("expected fallback-held on evo during kine outage, got %+v", dec)
	}

	// Both kine AND evo PG18 fail -> falls back to protocol-probed healthy dgx.
	healthy["10.0.0.57:5432"] = false
	dec = dgx.Reconcile(context.Background())
	if dec.Node != "dgx" || dec.Source != "fallback-probe" || !dec.KineDegraded {
		t.Fatalf("expected fallback-probe to dgx when kine+evo down, got %+v", dec)
	}
}

func TestElectorPartitionNoSplitBrainAndConvergeOnHeal(t *testing.T) {
	// Majority 2/3 CFT quorum store (dgx + van) vs partitioned minority node (evo).
	majorityStore := newMemKineStore()
	partitionedStore := newMemKineStore()
	partitionedStore.setUnavailable(true) // minority side cannot reach 2/3 kine quorum

	now := time.Date(2026, 12, 9, 21, 0, 0, 0, time.UTC)
	clock := func() time.Time { return now }

	// Seed evo epoch=1 before partition.
	_, _, err := majorityStore.Create(context.Background(), defaultWriterLeaseKey, WriterLease{
		Node:      "evo",
		IP:        "10.0.0.57",
		Epoch:     1,
		TTLSec:    15,
		UpdatedAt: now,
		ExpiresAt: now.Add(15 * time.Second),
	})
	if err != nil {
		t.Fatal(err)
	}

	// Evo is partitioned from kine majority (cannot commit lease renewals or epoch changes).
	evo := NewWriterElector(ElectorConfig{
		Store: partitionedStore, SelfNode: "evo", SelfIP: "10.0.0.57", PreferredNode: "evo",
		Peers: testPeers, LeaseTTL: 15 * time.Second, TakeoverJitter: 0,
		ProbePG: func(addr string) bool { return addr == "10.0.0.57:5432" }, Now: clock,
	})
	dgx := NewWriterElector(ElectorConfig{
		Store: majorityStore, SelfNode: "dgx", SelfIP: "10.0.0.19", PreferredNode: "evo",
		Peers: testPeers, LeaseTTL: 15 * time.Second, TakeoverJitter: 0,
		ProbePG: func(addr string) bool { return addr != "10.0.0.57:5432" }, Now: clock,
	})

	// Advance past 15s lease TTL.
	now = now.Add(16 * time.Second)

	// Majority (dgx) legitimately takes over at epoch=2.
	decDgx := dgx.Reconcile(context.Background())
	if decDgx.Node != "dgx" || decDgx.Epoch != 2 || decDgx.Source != "kine-takeover" {
		t.Fatalf("expected majority dgx takeover at epoch=2, got %+v", decDgx)
	}

	// Partitioned minority (evo) sees kine degraded and NEVER increments or commits a competing epoch.
	decEvo := evo.Reconcile(context.Background())
	if !decEvo.KineDegraded || decEvo.Epoch != 0 {
		t.Fatalf("partitioned evo must be marked kine-degraded with no forged epoch, got %+v", decEvo)
	}

	// Partition heals: evo reconnects to majorityStore and immediately converges to dgx epoch=2.
	evo.store = majorityStore
	evo.probePG = func(addr string) bool { return true }
	now = now.Add(2 * time.Second)
	decEvo = evo.Reconcile(context.Background())
	if decEvo.Node != "dgx" || decEvo.Epoch != 2 || decEvo.KineDegraded {
		t.Fatalf("healed evo must immediately converge to majority writer dgx epoch=2, got %+v", decEvo)
	}
}

func TestCheckPGRejectsHungTCPAndAcceptsPG(t *testing.T) {
	// 1. Hung TCP listener: accepts connection but never replies.
	hungLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer hungLn.Close()
	go func() {
		for {
			c, err := hungLn.Accept()
			if err != nil {
				return
			}
			// Intentionally hold connection open without writing anything.
			go func(conn net.Conn) {
				time.Sleep(2 * time.Second)
				_ = conn.Close()
			}(c)
		}
	}()

	start := time.Now()
	if checkPGWithTimeout(hungLn.Addr().String(), 200*time.Millisecond) {
		t.Fatal("checkPG must reject hung TCP listener")
	}
	if elapsed := time.Since(start); elapsed > 1*time.Second {
		t.Fatalf("checkPG hung too long on wedged socket: %v", elapsed)
	}

	// 2. Healthy PG SSLRequest responder replying 'N'.
	pgLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer pgLn.Close()
	go func() {
		for {
			c, err := pgLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 8)
				if _, err := conn.Read(buf); err == nil {
					_, _ = conn.Write([]byte{'N'})
				}
			}(c)
		}
	}()

	if !checkPGWithTimeout(pgLn.Addr().String(), 500*time.Millisecond) {
		t.Fatal("checkPG must accept valid PostgreSQL SSLRequest 'N' reply")
	}
}

func TestCheckHTTPRejects502AndHungTCP(t *testing.T) {
	serveOneLine := func(line string) (string, func()) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					r := bufio.NewReader(conn)
					_, _ = r.ReadString('\n')
					if line != "" {
						_, _ = conn.Write([]byte(line + "\r\n\r\n"))
					} else {
						time.Sleep(2 * time.Second)
					}
				}(c)
			}
		}()
		return ln.Addr().String(), func() { _ = ln.Close() }
	}

	okAddr, stopOK := serveOneLine("HTTP/1.1 403 Forbidden")
	defer stopOK()
	if !checkHTTPWithTimeout(okAddr, 300*time.Millisecond) {
		t.Fatal("expected HTTP 403 (S3 gateway) to pass checkHTTP")
	}

	badAddr, stopBad := serveOneLine("HTTP/1.1 502 Bad Gateway")
	defer stopBad()
	if checkHTTPWithTimeout(badAddr, 300*time.Millisecond) {
		t.Fatal("expected HTTP 502 Bad Gateway to fail checkHTTP")
	}

	hungAddr, stopHung := serveOneLine("")
	defer stopHung()
	if checkHTTPWithTimeout(hungAddr, 200*time.Millisecond) {
		t.Fatal("expected hung HTTP socket to fail checkHTTP")
	}
}

func TestPickReadReplicaLocalFirst(t *testing.T) {
	peers := []string{"10.0.0.57", "10.0.0.19", "10.0.0.235"}

	got := pickReadReplica("127.0.0.1:5432", peers, func(addr string) bool { return true })
	if got != "127.0.0.1:5432" {
		t.Fatalf("expected local PG18 first, got %q", got)
	}

	got = pickReadReplica("127.0.0.1:5432", peers, func(addr string) bool { return addr == "10.0.0.19:5432" })
	if got != "10.0.0.19:5432" {
		t.Fatalf("expected peer fallback when local PG18 unhealthy, got %q", got)
	}
}

func TestQuerySentinelMasterQuorumAndPing(t *testing.T) {
	// Start mock Hanzo KV server responding +PONG to PING.
	kvLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer kvLn.Close()
	go func() {
		for {
			c, err := kvLn.Accept()
			if err != nil {
				return
			}
			go func(conn net.Conn) {
				defer conn.Close()
				buf := make([]byte, 64)
				n, err := conn.Read(buf)
				if err == nil && strings.Contains(string(buf[:n]), "PING") {
					_, _ = conn.Write([]byte("+PONG\r\n"))
				}
			}(c)
		}
	}()

	masterAddr := kvLn.Addr().String()
	host, port, _ := net.SplitHostPort(masterAddr)

	// Start 2 mock Hanzo KV Sentinels reporting masterAddr and 1 stale sentinel.
	startSentinel := func(h, p string) (string, func()) {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		go func() {
			for {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				go func(conn net.Conn) {
					defer conn.Close()
					buf := make([]byte, 128)
					_, _ = conn.Read(buf)
					reply := fmt.Sprintf("*2\r\n$%d\r\n%s\r\n$%d\r\n%s\r\n", len(h), h, len(p), p)
					_, _ = conn.Write([]byte(reply))
				}(c)
			}
		}()
		return ln.Addr().String(), func() { _ = ln.Close() }
	}

	s1, stop1 := startSentinel(host, port)
	defer stop1()
	s2, stop2 := startSentinel(host, port)
	defer stop2()
	s3, stop3 := startSentinel("127.0.0.1", "1") // dead/stale port
	defer stop3()

	got := querySentinelMaster([]string{s3, s1, s2}, "hanzo-kv")
	if got != masterAddr {
		t.Fatalf("expected quorum-verified Hanzo KV master %q, got %q", masterAddr, got)
	}
}

func TestConfigJSONOverlayAndArrayLists(t *testing.T) {
	cfg := DefaultConfig()
	overlay := `{
		"node_id": "dgx",
		"peers": ["evo=10.0.0.57", "dgx=10.0.0.19"],
		"kine_endpoints": "127.0.0.1:2379",
		"pg_lease_ttl_secs": 20,
		"enso_listen": "",
		"interval_secs": 5
	}`
	if err := json.Unmarshal([]byte(overlay), &cfg); err != nil {
		t.Fatalf("unmarshal overlay: %v", err)
	}
	if cfg.NodeID != "dgx" {
		t.Fatalf("expected node_id=dgx, got %q", cfg.NodeID)
	}
	if cfg.Peers != "evo=10.0.0.57,dgx=10.0.0.19" {
		t.Fatalf("expected array peers joined as CSV, got %q", cfg.Peers)
	}
	if cfg.KineEndpoints != "127.0.0.1:2379" {
		t.Fatalf("expected kine_endpoints override, got %q", cfg.KineEndpoints)
	}
	if cfg.PGLeaseTTLSecs != 20 || cfg.IntervalSecs != 5 {
		t.Fatalf("unexpected ttl/interval: %d / %d", cfg.PGLeaseTTLSecs, cfg.IntervalSecs)
	}
	if cfg.EnsoListen != "" {
		t.Fatalf("expected explicit empty enso_listen to disable listener, got %q", cfg.EnsoListen)
	}
	// Omitted fields retain DefaultConfig values.
	if cfg.PGListen != "127.0.0.1:5435" || cfg.SentinelName != "hanzo-kv" {
		t.Fatalf("expected omitted defaults preserved, got pg_listen=%q sentinel_name=%q", cfg.PGListen, cfg.SentinelName)
	}
}

func TestStartStatusForwardAndGracefulStop(t *testing.T) {
	// Wait briefly for any goroutines from earlier tests to settle before capturing baseline.
	runtime.GC()
	time.Sleep(50 * time.Millisecond)

	// Start a mock HTTP/echo backend so we can verify real TCP forwarding and clean shutdown.
	backendLn, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	var backendWG sync.WaitGroup
	var backendConnsMu sync.Mutex
	backendConns := make(map[net.Conn]struct{})
	backendWG.Add(1)
	go func() {
		defer backendWG.Done()
		for {
			c, err := backendLn.Accept()
			if err != nil {
				return
			}
			backendConnsMu.Lock()
			backendConns[c] = struct{}{}
			backendConnsMu.Unlock()
			backendWG.Add(1)
			go func(conn net.Conn) {
				defer backendWG.Done()
				defer func() {
					backendConnsMu.Lock()
					delete(backendConns, conn)
					backendConnsMu.Unlock()
					_ = conn.Close()
				}()
				r := bufio.NewReader(conn)
				line, err := r.ReadString('\n')
				if err != nil {
					return
				}
				if strings.HasPrefix(line, "HEAD ") {
					_, _ = conn.Write([]byte("HTTP/1.1 200 OK\r\nContent-Length: 0\r\n\r\n"))
					return
				}
				// Echo payload and hold connection open until peer closes.
				_, _ = conn.Write([]byte("ECHO:" + line))
				_, _ = io.Copy(io.Discard, r)
			}(c)
		}
	}()
	defer func() {
		_ = backendLn.Close()
		backendConnsMu.Lock()
		for c := range backendConns {
			_ = c.Close()
		}
		backendConnsMu.Unlock()
		backendWG.Wait()
	}()

	backendAddr := backendLn.Addr().String()

	// Capture baseline goroutine count after mock backend is running.
	baselineGoroutines := runtime.NumGoroutine()

	cfg := Config{
		NodeID:          "local",
		Peers:           "",
		PreferredWriter: "",
		KineEndpoints:   "",
		PGLeaseKey:      "/hanzo/ha/pg/writer",
		PGLeaseTTLSecs:  15,
		PGListen:        "127.0.0.1:0",
		PGZapListen:     "127.0.0.1:0",
		PGReadListen:    "127.0.0.1:0",
		Sentinels:       "",
		SentinelName:    "hanzo-kv",
		KVListen:        "127.0.0.1:0",
		S3Hosts:         backendAddr,
		S3Listen:        "127.0.0.1:0",
		EnsoListen:      "127.0.0.1:0",
		EnsoHosts:       backendAddr,
		ZenListen:       "127.0.0.1:0",
		ZenHosts:        backendAddr,
		KaiListen:       "127.0.0.1:0",
		KaiHosts:        backendAddr,
		IntervalSecs:    1,
	}

	h, err := Start(cfg)
	if err != nil {
		t.Fatalf("Start failed: %v", err)
	}
	if !h.Running() {
		t.Fatal("expected Handle.Running() == true after Start")
	}

	st := h.Status()
	if !st.Running {
		t.Fatalf("expected Status().Running == true, got %+v", st)
	}
	if st.S3 != backendAddr || st.Enso != backendAddr || st.Zen != backendAddr || st.Kai != backendAddr {
		t.Fatalf("expected HTTP pools to target %s, got s3=%q enso=%q zen=%q kai=%q",
			backendAddr, st.S3, st.Enso, st.Zen, st.Kai)
	}
	if len(st.Listeners) != 8 {
		t.Fatalf("expected 8 active listeners, got %d: %+v", len(st.Listeners), st.Listeners)
	}
	for name, ls := range st.Listeners {
		if !ls.Active {
			t.Fatalf("expected listener %s active, got %+v", name, ls)
		}
		if ls.Listen == "" || strings.HasSuffix(ls.Listen, ":0") {
			t.Fatalf("expected concrete ephemeral address for %s, got %q", name, ls.Listen)
		}
	}

	// Verify Status marshals cleanly to JSON with expected top-level keys.
	rawJSON, err := json.Marshal(st)
	if err != nil {
		t.Fatalf("json.Marshal(Status): %v", err)
	}
	var decoded map[string]any
	if err := json.Unmarshal(rawJSON, &decoded); err != nil {
		t.Fatalf("json.Unmarshal(Status): %v", err)
	}
	for _, key := range []string{"running", "node", "ip", "pg_writer", "pg_zap", "pg_read", "kv_master", "s3", "enso", "zen", "kai", "listeners"} {
		if _, ok := decoded[key]; !ok {
			t.Fatalf("missing key %q in Status JSON: %s", key, string(rawJSON))
		}
	}

	// Open a live TCP connection through the S3 forwarder, exchange data, and leave it
	// open across Stop() to prove active proxy connections are torn down cleanly.
	s3ListenAddr := st.Listeners["s3"].Listen
	clientConn, err := net.DialTimeout("tcp", s3ListenAddr, time.Second)
	if err != nil {
		t.Fatalf("dial s3 proxy %s: %v", s3ListenAddr, err)
	}
	defer clientConn.Close()
	_ = clientConn.SetDeadline(time.Now().Add(2 * time.Second))
	if _, err := clientConn.Write([]byte("hello-proxy\n")); err != nil {
		t.Fatalf("write through proxy: %v", err)
	}
	respLine, err := bufio.NewReader(clientConn).ReadString('\n')
	if err != nil {
		t.Fatalf("read echoed response through proxy: %v", err)
	}
	if respLine != "ECHO:hello-proxy\n" {
		t.Fatalf("unexpected proxied response: %q", respLine)
	}

	// Stop the proxy gracefully (idempotent on repeated calls).
	h.Stop()
	h.Stop()

	if h.Running() {
		t.Fatal("expected Handle.Running() == false after Stop")
	}
	if postSt := h.Status(); postSt.Running {
		t.Fatalf("expected Status().Running == false after Stop, got %+v", postSt)
	}

	// Verify all bound sockets are closed and refuse new connections.
	for name, ls := range st.Listeners {
		c, dialErr := net.DialTimeout("tcp", ls.Listen, 200*time.Millisecond)
		if dialErr == nil {
			_ = c.Close()
			t.Fatalf("listener %s (%s) still accepting connections after Stop", name, ls.Listen)
		}
	}

	// Verify zero goroutine leaks (allow brief scheduler settle).
	deadline := time.Now().Add(2 * time.Second)
	for {
		runtime.Gosched()
		cur := runtime.NumGoroutine()
		if cur <= baselineGoroutines {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak after Stop: baseline=%d current=%d", baselineGoroutines, cur)
		}
		time.Sleep(25 * time.Millisecond)
	}
}

func TestStartBindConflictCleansUp(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()

	baselineGoroutines := runtime.NumGoroutine()

	// PGListen binds cleanly on :0, then KVListen collides with occupied port.
	_, err = Start(Config{
		PGListen: "127.0.0.1:0",
		KVListen: occupied.Addr().String(),
	})
	if err == nil {
		t.Fatal("expected Start to fail on required listener port conflict")
	}

	deadline := time.Now().Add(time.Second)
	for {
		runtime.Gosched()
		if runtime.NumGoroutine() <= baselineGoroutines {
			break
		}
		if time.Now().After(deadline) {
			t.Fatalf("goroutine leak after failed Start: baseline=%d current=%d", baselineGoroutines, runtime.NumGoroutine())
		}
		time.Sleep(20 * time.Millisecond)
	}
}
