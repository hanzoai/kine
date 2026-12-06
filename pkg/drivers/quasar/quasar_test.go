package quasar

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
)

func noErr(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatalf("unexpected error: %v", err)
	}
}

func expEqual[T comparable](t *testing.T, want, got T) {
	t.Helper()
	if got != want {
		t.Fatalf("expected %v, got %v", want, got)
	}
}

func expErr(t *testing.T, want, got error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("expected error %v, got %v", want, got)
	}
}

func newSingleNode(t *testing.T, dir string) (*Backend, context.Context) {
	t.Helper()
	if dir == "" {
		dir = t.TempDir()
	}
	ctx := t.Context()
	b, err := Open(ctx, &Config{
		DataDir:           dir,
		NodeID:            "single",
		Quorum:            1,
		HeartbeatInterval: 50 * time.Millisecond,
		LeaseTimeout:      150 * time.Millisecond,
		RPCTimeout:        2 * time.Second,
		SyncWrites:        true,
	})
	noErr(t, err)
	t.Cleanup(func() { _ = b.Close() })
	return b, ctx
}

func freeLocalAddr(t *testing.T) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	addr := ln.Addr().String()
	_ = ln.Close()
	return addr
}

func waitUntil(t *testing.T, timeout time.Duration, desc string, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(15 * time.Millisecond)
	}
	t.Fatalf("timed out after %s waiting for: %s", timeout, desc)
}

// ── DSN & Driver Registration Tests ──────────────────────────────────────────

func TestParseConfigAndDriverRegistry(t *testing.T) {
	dir := t.TempDir()
	dsn := fmt.Sprintf("quasar://%s?node-id=evo&listen=127.0.0.1:0&peers=evo@127.0.0.1:2380,dgx@127.0.0.1:2381,van@127.0.0.1:2382&quorum=2&heartbeat-interval=100ms&lease-timeout=300ms", dir)
	cfg := &drivers.Config{
		Endpoint:       dsn,
		Scheme:         "quasar",
		DataSourceName: dsn[len("quasar://"):],
	}
	qcfg, err := parseConfig(cfg)
	noErr(t, err)
	expEqual(t, dir, qcfg.DataDir)
	expEqual(t, "evo", qcfg.NodeID)
	expEqual(t, "127.0.0.1:0", qcfg.ListenAddr)
	expEqual(t, "127.0.0.1:2380", qcfg.AdvertiseAddr)
	expEqual(t, 3, len(qcfg.Peers))
	expEqual(t, 2, qcfg.Quorum)
	expEqual(t, 100*time.Millisecond, qcfg.HeartbeatInterval)
	expEqual(t, 300*time.Millisecond, qcfg.LeaseTimeout)

	// Verify drivers.New resolves registered "quasar" scheme.
	ctx, cancel := context.WithCancel(context.Background())
	var wg sync.WaitGroup
	leaderElect, backend, err := drivers.New(ctx, &wg, &drivers.Config{
		Endpoint: fmt.Sprintf("quasar://%s?node-id=solo", t.TempDir()),
	})
	noErr(t, err)
	expEqual(t, false, leaderElect)
	noErr(t, backend.Start(ctx))

	rev, err := backend.CurrentRevision(ctx)
	noErr(t, err)
	if rev < 2 {
		t.Fatalf("expected Start() to seed health key to rev>=2, got %d", rev)
	}

	cancel()
	wg.Wait()
}

// ── Single-Node MVCC CRUD, CAS, List, ListStream, Count, Watch, Compact ──────

func TestSingleNodeCRUDAndCAS(t *testing.T) {
	b, ctx := newSingleNode(t, "")

	// Create
	rev1, err := b.Create(ctx, "/test/a", []byte("v1"), 5)
	noErr(t, err)
	expEqual(t, int64(1), rev1)

	// Duplicate create -> ErrKeyExists
	_, err = b.Create(ctx, "/test/a", []byte("dup"), 0)
	expErr(t, server.ErrKeyExists, err)

	// Get
	rev, kv, err := b.Get(ctx, "/test/a", 0, false)
	noErr(t, err)
	expEqual(t, int64(1), rev)
	expEqual(t, "/test/a", kv.Key)
	expEqual(t, "v1", string(kv.Value))
	expEqual(t, int64(1), kv.CreateRevision)
	expEqual(t, int64(1), kv.ModRevision)
	expEqual(t, int64(1), kv.Version)
	expEqual(t, int64(5), kv.Lease)

	// Nonexistent Get
	_, kv, err = b.Get(ctx, "/test/missing", 0, false)
	noErr(t, err)
	if kv != nil {
		t.Fatalf("expected nil kv for missing key, got %+v", kv)
	}

	// Future revision Get -> ErrFutureRev
	_, _, err = b.Get(ctx, "/test/a", 99, false)
	expErr(t, server.ErrFutureRev, err)

	// Update with valid revision
	rev2, kv, ok, err := b.Update(ctx, "/test/a", []byte("v2"), rev1, 0)
	noErr(t, err)
	expEqual(t, true, ok)
	expEqual(t, int64(2), rev2)
	expEqual(t, "v2", string(kv.Value))
	expEqual(t, int64(1), kv.CreateRevision)
	expEqual(t, int64(2), kv.ModRevision)
	expEqual(t, int64(2), kv.Version)

	// Update with stale revision -> false (and returns current KV)
	curRev, staleKV, ok, err := b.Update(ctx, "/test/a", []byte("v3"), rev1, 0)
	noErr(t, err)
	expEqual(t, false, ok)
	expEqual(t, int64(2), curRev)
	expEqual(t, "v2", string(staleKV.Value))

	// Historical Get at rev1
	_, oldKV, err := b.Get(ctx, "/test/a", rev1, false)
	noErr(t, err)
	expEqual(t, "v1", string(oldKV.Value))

	// Delete with stale revision -> false
	_, _, ok, err = b.Delete(ctx, "/test/a", rev1)
	noErr(t, err)
	expEqual(t, false, ok)

	// Delete with matching revision -> true
	rev3, delKV, ok, err := b.Delete(ctx, "/test/a", rev2)
	noErr(t, err)
	expEqual(t, true, ok)
	expEqual(t, int64(3), rev3)
	expEqual(t, "v2", string(delKV.Value))
	expEqual(t, rev2, delKV.ModRevision)

	// Delete already deleted -> false
	_, _, ok, err = b.Delete(ctx, "/test/a", 0)
	noErr(t, err)
	expEqual(t, false, ok)

	// Re-create after delete resets CreateRevision and Version
	rev4, err := b.Create(ctx, "/test/a", []byte("reborn"), 0)
	noErr(t, err)
	expEqual(t, int64(4), rev4)

	_, kv, err = b.Get(ctx, "/test/a", 0, false)
	noErr(t, err)
	expEqual(t, "reborn", string(kv.Value))
	expEqual(t, int64(4), kv.CreateRevision)
	expEqual(t, int64(1), kv.Version)

	// Force delete (revision=0)
	rev5, _, ok, err := b.Delete(ctx, "/test/a", 0)
	noErr(t, err)
	expEqual(t, true, ok)
	expEqual(t, int64(5), rev5)
}

func TestSingleNodeListStreamCount(t *testing.T) {
	b, ctx := newSingleNode(t, "")

	keys := []string{"/test/c", "/test/a", "/test/b", "/test/a/1", "/test/d"}
	for _, k := range keys {
		_, err := b.Create(ctx, k, []byte("val-"+k), 0)
		noErr(t, err)
	}
	// Delete /test/d so list excludes tombstones.
	_, _, ok, err := b.Delete(ctx, "/test/d", 0)
	noErr(t, err)
	expEqual(t, true, ok)

	// List range sorted
	rev, kvs, err := b.List(ctx, "/test/", "/test0", 0, 0, false)
	noErr(t, err)
	expEqual(t, int64(6), rev)
	expEqual(t, 4, len(kvs))
	wantOrder := []string{"/test/a", "/test/a/1", "/test/b", "/test/c"}
	for i, want := range wantOrder {
		expEqual(t, want, kvs[i].Key)
		expEqual(t, "val-"+want, string(kvs[i].Value))
	}

	// KeysOnly
	_, koKVs, err := b.List(ctx, "/test/", "/test0", 2, 0, true)
	noErr(t, err)
	expEqual(t, 2, len(koKVs))
	if koKVs[0].Value != nil || koKVs[1].Value != nil {
		t.Fatal("expected nil values when keysOnly=true")
	}

	// Count at latest and historical rev (rev=5 includes /test/d before deletion)
	_, cnt, err := b.Count(ctx, "/test/", "/test0", 0)
	noErr(t, err)
	expEqual(t, int64(4), cnt)

	_, histCnt, err := b.Count(ctx, "/test/", "/test0", 5)
	noErr(t, err)
	expEqual(t, int64(5), histCnt)

	// ListStream
	res := b.ListStream(ctx, "/test/", "/test0", 0, 0, false)
	expEqual(t, int64(6), res.CurrentRevision)
	var streamed []string
	for kv := range res.KVc {
		streamed = append(streamed, kv.Key)
	}
	if serr := <-res.Errorc; serr != nil {
		t.Fatalf("unexpected ListStream error: %v", serr)
	}
	expEqual(t, len(wantOrder), len(streamed))
	for i, want := range wantOrder {
		expEqual(t, want, streamed[i])
	}
}

func TestSingleNodeWatchAndCompact(t *testing.T) {
	b, ctx := newSingleNode(t, "")

	r1, err := b.Create(ctx, "/w/a", []byte("1"), 0)
	noErr(t, err)
	r2, _, _, err := b.Update(ctx, "/w/a", []byte("2"), r1, 0)
	noErr(t, err)
	_, err = b.Create(ctx, "/w/b", []byte("b1"), 0)
	noErr(t, err)

	// Watch from rev 1 receives initial historical batch + live updates
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	wr := b.Watch(wctx, 1)
	expEqual(t, int64(0), wr.CompactRevision)

	initBatch := <-wr.Eventc
	expEqual(t, 3, len(initBatch.Events))
	expEqual(t, true, initBatch.Events[0].Create)
	expEqual(t, "/w/a", initBatch.Events[0].KV.Key)
	expEqual(t, false, initBatch.Events[1].Create)
	expEqual(t, "1", string(initBatch.Events[1].PrevKV.Value))
	expEqual(t, "2", string(initBatch.Events[1].KV.Value))

	// Trigger live delete event
	_, _, ok, err := b.Delete(ctx, "/w/a", r2)
	noErr(t, err)
	expEqual(t, true, ok)

	select {
	case liveBatch := <-wr.Eventc:
		expEqual(t, 1, len(liveBatch.Events))
		expEqual(t, true, liveBatch.Events[0].Delete)
		expEqual(t, "/w/a", liveBatch.Events[0].KV.Key)
		expEqual(t, "2", string(liveBatch.Events[0].PrevKV.Value))
	case <-time.After(2 * time.Second):
		t.Fatal("timed out waiting for live watch event")
	}

	// Compact at rev 3
	sizeBefore, _ := b.DbSize(ctx)
	curRev, err := b.Compact(ctx, 3)
	noErr(t, err)
	expEqual(t, int64(4), curRev)
	sizeAfter, _ := b.DbSize(ctx)
	if sizeAfter <= 0 || sizeAfter >= sizeBefore {
		t.Logf("note: compact size before=%d after=%d", sizeBefore, sizeAfter)
	}

	// Reads below compact boundary -> ErrCompacted
	_, _, err = b.List(ctx, "/w/", "/w0", 0, 2, false)
	expErr(t, server.ErrCompacted, err)

	// Reads at compact boundary still succeed
	_, kvs, err := b.List(ctx, "/w/", "/w0", 0, 3, false)
	noErr(t, err)
	expEqual(t, 2, len(kvs))

	// Watch below compact boundary reports CompactRevision
	wrComp := b.Watch(ctx, 1)
	expEqual(t, int64(3), wrComp.CompactRevision)

	// Compact future rev -> ErrFutureRev, already compacted -> ErrCompacted
	_, err = b.Compact(ctx, 99)
	expErr(t, server.ErrFutureRev, err)
	_, err = b.Compact(ctx, 2)
	expErr(t, server.ErrCompacted, err)
}

// ── Durable ZAP WAL Crash-Recovery Test ──────────────────────────────────────

func TestCrashRecoveryFromZAPWAL(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	b1, err := Open(ctx, &Config{
		DataDir:    dir,
		NodeID:     "recover-node",
		Quorum:     1,
		SyncWrites: true,
	})
	noErr(t, err)

	r1, err := b1.Create(ctx, "/k/alpha", []byte("one"), 0)
	noErr(t, err)
	r2, _, ok, err := b1.Update(ctx, "/k/alpha", []byte("two"), r1, 10)
	noErr(t, err)
	expEqual(t, true, ok)
	r3, err := b1.Create(ctx, "/k/beta", []byte("b-val"), 0)
	noErr(t, err)
	r4, err := b1.Create(ctx, "/k/gamma", []byte("g-val"), 0)
	noErr(t, err)
	_, _, ok, err = b1.Delete(ctx, "/k/gamma", r4)
	noErr(t, err)
	expEqual(t, true, ok)

	// Compact at r2 (triggers atomic snapshot rewrite), then append another write after compaction.
	_, err = b1.Compact(ctx, r2)
	noErr(t, err)
	r6, err := b1.Create(ctx, "/k/delta", []byte("d-val"), 0)
	noErr(t, err)
	expEqual(t, int64(6), r6)
	noErr(t, b1.Close())

	// Simulate an unclean crash mid-write by appending partial garbage bytes to kine.zap.log.
	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	noErr(t, err)
	_, err = f.Write([]byte{'Z', 'A', 'P', '1', 1, 1, 0, 0, 99, 0, 0}) // truncated header/frame
	noErr(t, err)
	noErr(t, f.Close())

	// Reopen from same data-dir and verify exact MVCC state recovery.
	b2, err := Open(ctx, &Config{
		DataDir:    dir,
		NodeID:     "recover-node",
		Quorum:     1,
		SyncWrites: true,
	})
	noErr(t, err)
	defer b2.Close()

	rev, err := b2.CurrentRevision(ctx)
	noErr(t, err)
	expEqual(t, int64(6), rev)

	// Verify compacted rev is preserved
	_, _, err = b2.Get(ctx, "/k/alpha", r1, false)
	expErr(t, server.ErrCompacted, err)

	// Verify /k/alpha recovered with exact version, createRev, modRev, lease
	_, kvAlpha, err := b2.Get(ctx, "/k/alpha", 0, false)
	noErr(t, err)
	expEqual(t, "two", string(kvAlpha.Value))
	expEqual(t, r1, kvAlpha.CreateRevision)
	expEqual(t, r2, kvAlpha.ModRevision)
	expEqual(t, int64(2), kvAlpha.Version)
	expEqual(t, int64(10), kvAlpha.Lease)

	// Verify /k/beta and /k/delta exist and /k/gamma remains deleted
	_, kvBeta, err := b2.Get(ctx, "/k/beta", 0, false)
	noErr(t, err)
	expEqual(t, "b-val", string(kvBeta.Value))
	expEqual(t, r3, kvBeta.ModRevision)

	_, kvGamma, err := b2.Get(ctx, "/k/gamma", 0, false)
	noErr(t, err)
	if kvGamma != nil {
		t.Fatalf("expected /k/gamma to stay deleted after recovery, got %+v", kvGamma)
	}

	_, kvDelta, err := b2.Get(ctx, "/k/delta", 0, false)
	noErr(t, err)
	expEqual(t, "d-val", string(kvDelta.Value))

	// Subsequent writes continue cleanly at rev=7
	r7, err := b2.Create(ctx, "/k/epsilon", []byte("e-val"), 0)
	noErr(t, err)
	expEqual(t, int64(7), r7)
}

// ── 3-Node Quasar Cluster N-1 Failover & Automatic Catch-Up Test ─────────────

type testCluster struct {
	t      *testing.T
	ids    []string
	addrs  []string
	dirs   []string
	peers  []PeerInfo
	nodes  []*Backend
	cancel []context.CancelFunc
}

func startThreeNodeCluster(t *testing.T) *testCluster {
	t.Helper()
	ids := []string{"dgx", "evo", "van"}
	addrs := []string{freeLocalAddr(t), freeLocalAddr(t), freeLocalAddr(t)}
	dirs := []string{t.TempDir(), t.TempDir(), t.TempDir()}
	peers := make([]PeerInfo, 3)
	for i := range ids {
		peers[i] = PeerInfo{ID: ids[i], Addr: addrs[i]}
	}

	tc := &testCluster{
		t:      t,
		ids:    ids,
		addrs:  addrs,
		dirs:   dirs,
		peers:  peers,
		nodes:  make([]*Backend, 3),
		cancel: make([]context.CancelFunc, 3),
	}

	for i := range ids {
		tc.startNode(i)
	}
	t.Cleanup(func() {
		for i := range tc.nodes {
			if tc.nodes[i] != nil {
				tc.killNode(i)
			}
		}
	})

	// Wait until all 3 nodes have quorum and agree on deterministic writer "dgx".
	waitUntil(t, 5*time.Second, "all 3 nodes form quorum with writer dgx", func() bool {
		for _, n := range tc.nodes {
			_, writer, hasQuorum, _, _ := n.ClusterStatus()
			if !hasQuorum || writer != "dgx" {
				return false
			}
		}
		return true
	})

	return tc
}

func (tc *testCluster) startNode(idx int) {
	tc.t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	peersCopy := make([]PeerInfo, len(tc.peers))
	copy(peersCopy, tc.peers)

	b, err := Open(ctx, &Config{
		DataDir:           tc.dirs[idx],
		NodeID:            tc.ids[idx],
		ListenAddr:        tc.addrs[idx],
		AdvertiseAddr:     tc.addrs[idx],
		Peers:             peersCopy,
		Quorum:            2,
		HeartbeatInterval: 40 * time.Millisecond,
		LeaseTimeout:      160 * time.Millisecond,
		RPCTimeout:        2 * time.Second,
		SyncWrites:        true,
	})
	noErr(tc.t, err)
	tc.nodes[idx] = b
	tc.cancel[idx] = cancel
}

func (tc *testCluster) killNode(idx int) {
	tc.t.Helper()
	if tc.cancel[idx] != nil {
		tc.cancel[idx]()
		tc.cancel[idx] = nil
	}
	if tc.nodes[idx] != nil {
		_ = tc.nodes[idx].Close()
		tc.nodes[idx] = nil
	}
}

func TestThreeNodeQuasarFailoverAndCatchUp(t *testing.T) {
	tc := startThreeNodeCluster(t)
	ctx := t.Context()

	// Start a watch on follower van (index 2) to confirm replicated watch delivery.
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	vanWatch := tc.nodes[2].Watch(wctx, 1)
	<-vanWatch.Eventc // consume initial empty batch

	// 1. Write on pinned writer (dgx) AND via follower forwarding (evo & van).
	rev1, err := tc.nodes[0].Create(ctx, "/cluster/k1", []byte("from-dgx"), 0)
	noErr(t, err)
	expEqual(t, int64(1), rev1)

	rev2, err := tc.nodes[1].Create(ctx, "/cluster/k2", []byte("forwarded-from-evo"), 0)
	noErr(t, err)
	expEqual(t, int64(2), rev2)

	rev3, err := tc.nodes[2].Create(ctx, "/cluster/k3", []byte("forwarded-from-van"), 0)
	noErr(t, err)
	expEqual(t, int64(3), rev3)

	// Verify all 3 nodes converge and serve identical linearizable reads.
	for i, n := range tc.nodes {
		for _, pair := range [][2]string{
			{"/cluster/k1", "from-dgx"},
			{"/cluster/k2", "forwarded-from-evo"},
			{"/cluster/k3", "forwarded-from-van"},
		} {
			_, kv, err := n.Get(ctx, pair[0], 0, false)
			noErr(t, err)
			if kv == nil || string(kv.Value) != pair[1] {
				t.Fatalf("node %s read %s = %+v, want %q", tc.ids[i], pair[0], kv, pair[1])
			}
		}
	}

	// Verify follower watch on van received replicated events.
	seen := map[string]bool{}
	watchDeadline := time.After(2 * time.Second)
	for len(seen) < 3 {
		select {
		case batch := <-vanWatch.Eventc:
			for _, ev := range batch.Events {
				seen[ev.KV.Key] = true
			}
		case <-watchDeadline:
			t.Fatalf("van watcher only saw %v, expected 3 keys", seen)
		}
	}

	// 2. KILL node 0 (dgx — the active Quasar writer!) to test N-1 failover.
	tc.killNode(0)

	// Wait for evo & van to fail over writer-pinning to "evo" with 2/3 quorum.
	waitUntil(t, 3*time.Second, "evo and van elect evo as writer with 2/3 quorum", func() bool {
		_, w1, q1, _, _ := tc.nodes[1].ClusterStatus()
		_, w2, q2, _, _ := tc.nodes[2].ClusterStatus()
		return q1 && q2 && w1 == "evo" && w2 == "evo"
	})

	// 3. Writes & updates MUST continue with 2/3 quorum (both direct on evo and forwarded from van).
	rev4, err := tc.nodes[1].Create(ctx, "/cluster/after-failover-1", []byte("evo-wrote"), 0)
	noErr(t, err)
	expEqual(t, int64(4), rev4)

	rev5, err := tc.nodes[2].Create(ctx, "/cluster/after-failover-2", []byte("van-forwarded"), 0)
	noErr(t, err)
	expEqual(t, int64(5), rev5)

	rev6, updatedKV, ok, err := tc.nodes[2].Update(ctx, "/cluster/k1", []byte("updated-during-failover"), rev1, 0)
	noErr(t, err)
	expEqual(t, true, ok)
	expEqual(t, int64(6), rev6)
	expEqual(t, "updated-during-failover", string(updatedKV.Value))

	// Reads on both surviving nodes reflect all writes.
	for _, idx := range []int{1, 2} {
		_, kv, err := tc.nodes[idx].Get(ctx, "/cluster/after-failover-2", 0, false)
		noErr(t, err)
		expEqual(t, "van-forwarded", string(kv.Value))
		_, k1, err := tc.nodes[idx].Get(ctx, "/cluster/k1", 0, false)
		noErr(t, err)
		expEqual(t, "updated-during-failover", string(k1.Value))
	}

	// 4. RESTART killed node 0 (dgx) from its data-dir and verify automatic delta catch-up!
	tc.startNode(0)

	waitUntil(t, 5*time.Second, "restarted dgx catches up to rev 6", func() bool {
		r, _ := tc.nodes[0].CurrentRevision(ctx)
		_, w, q, _, _ := tc.nodes[0].ClusterStatus()
		return q && r == 6 && w == "dgx"
	})

	// Verify dgx has every key committed while it was down.
	for _, pair := range [][2]string{
		{"/cluster/k1", "updated-during-failover"},
		{"/cluster/k2", "forwarded-from-evo"},
		{"/cluster/k3", "forwarded-from-van"},
		{"/cluster/after-failover-1", "evo-wrote"},
		{"/cluster/after-failover-2", "van-forwarded"},
	} {
		_, kv, err := tc.nodes[0].Get(ctx, pair[0], 0, false)
		noErr(t, err)
		if kv == nil || string(kv.Value) != pair[1] {
			t.Fatalf("rejoined dgx read %s = %+v, want %q", pair[0], kv, pair[1])
		}
	}

	// 5. Writes after rejoin commit cleanly across all 3 nodes.
	rev7, err := tc.nodes[0].Create(ctx, "/cluster/post-rejoin", []byte("back-in-action"), 0)
	noErr(t, err)
	expEqual(t, int64(7), rev7)

	for i, n := range tc.nodes {
		_, kv, err := n.Get(ctx, "/cluster/post-rejoin", 0, false)
		noErr(t, err)
		if kv == nil || string(kv.Value) != "back-in-action" {
			t.Fatalf("node %s missing post-rejoin key: %+v", tc.ids[i], kv)
		}
	}

	// 6. Test post-compaction snapshot catch-up: kill van, write + compact on {dgx, evo}, restart van.
	tc.killNode(2)
	waitUntil(t, 3*time.Second, "dgx and evo keep quorum after van down", func() bool {
		_, _, q0, _, _ := tc.nodes[0].ClusterStatus()
		_, _, q1, _, _ := tc.nodes[1].ClusterStatus()
		return q0 && q1
	})

	rev8, err := tc.nodes[0].Create(ctx, "/cluster/pre-compact", []byte("snap-test"), 0)
	noErr(t, err)
	expEqual(t, int64(8), rev8)
	_, err = tc.nodes[0].Compact(ctx, 8)
	noErr(t, err)
	rev9, err := tc.nodes[1].Create(ctx, "/cluster/post-compact", []byte("after-snap"), 0)
	noErr(t, err)
	expEqual(t, int64(9), rev9)

	// Restart van (stuck at rev=7 < compactRev=8) -> must catch up via full ZAP snapshot!
	tc.startNode(2)
	waitUntil(t, 5*time.Second, "restarted van catches up via snapshot to rev 9", func() bool {
		r, _ := tc.nodes[2].CurrentRevision(ctx)
		return r == 9
	})
	_, kvSnap, err := tc.nodes[2].Get(ctx, "/cluster/post-compact", 0, false)
	noErr(t, err)
	expEqual(t, "after-snap", string(kvSnap.Value))
	_, _, err = tc.nodes[2].Get(ctx, "/cluster/k1", 5, false)
	expErr(t, server.ErrCompacted, err)
}

func TestQuorumLeaseFencingRejectsMinorityWrites(t *testing.T) {
	tc := startThreeNodeCluster(t)
	ctx := t.Context()

	_, err := tc.nodes[0].Create(ctx, "/fence/ok", []byte("quorum"), 0)
	noErr(t, err)

	// Kill 2 of 3 nodes -> remaining node (van) has 1/3 < quorum(2).
	tc.killNode(0)
	tc.killNode(1)

	waitUntil(t, 3*time.Second, "isolated van loses quorum", func() bool {
		_, _, hasQuorum, _, _ := tc.nodes[2].ClusterStatus()
		return !hasQuorum
	})

	// Writes and linearizable reads MUST be fenced with ErrNoLeader.
	_, err = tc.nodes[2].Create(ctx, "/fence/split-brain", []byte("must-fail"), 0)
	expErr(t, server.ErrNoLeader, err)

	_, _, err = tc.nodes[2].Get(ctx, "/fence/ok", 0, false)
	expErr(t, server.ErrNoLeader, err)

	// Verify local WAL did NOT record the fenced write.
	rev, err := tc.nodes[2].CurrentRevision(ctx)
	noErr(t, err)
	expEqual(t, int64(1), rev)
}

func TestTTLExpiration(t *testing.T) {
	b, ctx := newSingleNode(t, "")
	noErr(t, b.Start(ctx))

	_, err := b.Create(ctx, "/ttl/ephemeral", []byte("bye-soon"), 1)
	noErr(t, err)

	_, kv, err := b.Get(ctx, "/ttl/ephemeral", 0, false)
	noErr(t, err)
	if kv == nil || string(kv.Value) != "bye-soon" {
		t.Fatalf("expected /ttl/ephemeral to exist initially, got %+v", kv)
	}

	waitUntil(t, 4*time.Second, "/ttl/ephemeral expires via ttl.Run", func() bool {
		_, kv, err := b.Get(ctx, "/ttl/ephemeral", 0, false)
		return err == nil && kv == nil
	})
}

func TestConcurrentReadsDuringCompaction(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	b, err := Open(ctx, &Config{
		DataDir:           dir,
		NodeID:            "node-a",
		Quorum:            1,
		HeartbeatInterval: 100 * time.Millisecond,
		LeaseTimeout:      500 * time.Millisecond,
		RPCTimeout:        2 * time.Second,
		SyncWrites:        true,
	})
	noErr(t, err)
	defer b.Close()
	noErr(t, b.Start(ctx))

	var lastRev int64
	for i := 0; i < 60; i++ {
		rev, err := b.Create(ctx, fmt.Sprintf("/k/%03d", i), []byte("payload-data"), 0)
		noErr(t, err)
		lastRev = rev
	}

	stop := make(chan struct{})
	errCh := make(chan error, 8)
	var wg sync.WaitGroup
	for g := 0; g < 4; g++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				select {
				case <-stop:
					return
				default:
					if _, _, err := b.List(ctx, "/k/", "/k0", 0, 0, false); err != nil {
						errCh <- err
						return
					}
					_, _, _, _ = b.store.Meta()
				}
			}
		}()
	}

	_, err = b.Compact(ctx, lastRev-5)
	noErr(t, err)

	close(stop)
	wg.Wait()
	close(errCh)
	for rerr := range errCh {
		t.Fatalf("concurrent read failed during compaction: %v", rerr)
	}
}

func TestFollowerWatchLinearizableCatchUp(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	aA := freeLocalAddr(t)
	aB := freeLocalAddr(t)
	aC := freeLocalAddr(t)
	peers := []PeerInfo{
		{ID: "node-a", Addr: aA},
		{ID: "node-b", Addr: aB},
		{ID: "node-c", Addr: aC},
	}

	mkNode := func(id, addr string) *Backend {
		b, err := Open(ctx, &Config{
			DataDir:           t.TempDir(),
			NodeID:            id,
			ListenAddr:        addr,
			AdvertiseAddr:     addr,
			Peers:             peers,
			Quorum:            2,
			HeartbeatInterval: 100 * time.Millisecond,
			LeaseTimeout:      1 * time.Second,
			RPCTimeout:        2 * time.Second,
			SyncWrites:        false,
		})
		noErr(t, err)
		return b
	}

	nA := mkNode("node-a", aA)
	defer nA.Close()
	nB := mkNode("node-b", aB)
	defer nB.Close()
	nC := mkNode("node-c", aC)
	defer nC.Close()

	noErr(t, nA.Start(ctx))
	noErr(t, nB.Start(ctx))
	noErr(t, nC.Start(ctx))

	waitUntil(t, 3*time.Second, "writer node-a elected with quorum", func() bool {
		_, w, q, _, _ := nB.ClusterStatus()
		return q && w == "node-a"
	})

	var lastRev int64
	for i := 0; i < 20; i++ {
		rev, err := nA.Create(ctx, fmt.Sprintf("/watch/%02d", i), []byte("val"), 0)
		noErr(t, err)
		lastRev = rev
	}

	// Open a Watch on follower node-c starting at lastRev; Watch must catch up
	// linearizably and return CurrentRevision >= lastRev without returning stale rev.
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	wr := nC.Watch(wctx, lastRev)
	if wr.CurrentRevision < lastRev {
		t.Fatalf("follower Watch returned stale revision %d < %d", wr.CurrentRevision, lastRev)
	}
}

func TestQuasarHungPeerDoesNotStallProbeOrWrites(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	// Peer C is a TCP blackhole: accepts connections and never replies (simulating a wedged node).
	blackholeLn, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	defer blackholeLn.Close()
	var accepted []net.Conn
	var accMu sync.Mutex
	go func() {
		for {
			c, err := blackholeLn.Accept()
			if err != nil {
				return
			}
			accMu.Lock()
			accepted = append(accepted, c)
			accMu.Unlock()
		}
	}()
	defer func() {
		accMu.Lock()
		for _, c := range accepted {
			_ = c.Close()
		}
		accMu.Unlock()
	}()

	aA := freeLocalAddr(t)
	aB := freeLocalAddr(t)
	aC := blackholeLn.Addr().String()
	peers := []PeerInfo{
		{ID: "node-a", Addr: aA},
		{ID: "node-b", Addr: aB},
		{ID: "node-c", Addr: aC},
	}

	mkNode := func(id, addr string) *Backend {
		b, err := Open(ctx, &Config{
			DataDir:           t.TempDir(),
			NodeID:            id,
			ListenAddr:        addr,
			AdvertiseAddr:     addr,
			Peers:             peers,
			Quorum:            2,
			HeartbeatInterval: 200 * time.Millisecond,
			LeaseTimeout:      6 * time.Second,
			RPCTimeout:        6 * time.Second,
			SyncWrites:        false,
		})
		noErr(t, err)
		return b
	}

	nA := mkNode("node-a", aA)
	defer nA.Close()
	nB := mkNode("node-b", aB)
	defer nB.Close()

	noErr(t, nA.Start(ctx))
	noErr(t, nB.Start(ctx))

	// After initial probe marks node-c failing, subsequent probePeers() and writes
	// on both writer (node-a) and follower (node-b) must stay fast (<500ms) instead
	// of stalling for probeTimeout (800ms-2s) or RPCTimeout (6s).
	start := time.Now()
	nB.cluster.probePeers()
	if elapsed := time.Since(start); elapsed > 400*time.Millisecond {
		t.Fatalf("probePeers stalled for %v despite healthy quorum", elapsed)
	}

	for i := 0; i < 10; i++ {
		wStart := time.Now()
		rev, err := nB.Create(ctx, fmt.Sprintf("/hung-peer/%02d", i), []byte("ok"), 0)
		noErr(t, err)
		if elapsed := time.Since(wStart); elapsed > 500*time.Millisecond {
			t.Fatalf("follower Create %d stalled for %v with hung 3rd peer", i, elapsed)
		}
		gotRev, kvs, err := nB.List(ctx, fmt.Sprintf("/hung-peer/%02d", i), "", 1, rev, false)
		noErr(t, err)
		if gotRev < rev || len(kvs) != 1 {
			t.Fatalf("follower List(rev=%d) returned gotRev=%d len=%d", rev, gotRev, len(kvs))
		}
	}
}

func TestAsyncSnapshotRewritePreservesConcurrentWrites(t *testing.T) {
	dir := t.TempDir()
	ctx := t.Context()

	b1, err := Open(ctx, &Config{
		DataDir:    dir,
		NodeID:     "rewrite-node",
		Quorum:     1,
		SyncWrites: true,
	})
	noErr(t, err)

	var r1 int64
	for i := 0; i < 20; i++ {
		rev, cerr := b1.Create(ctx, fmt.Sprintf("/k/%02d", i), []byte("initial"), 0)
		noErr(t, cerr)
		if i == 0 {
			r1 = rev
		}
	}
	_, _, _, err = b1.Update(ctx, "/k/00", []byte("updated-0"), r1, 0)
	noErr(t, err)
	_, err = b1.Compact(ctx, 10)
	noErr(t, err)

	// Force a staged background rewrite while concurrent writes and a second compact run.
	done := make(chan error, 1)
	go func() {
		done <- b1.store.rewriteCompactedWAL()
	}()

	for i := 20; i < 40; i++ {
		_, cerr := b1.Create(ctx, fmt.Sprintf("/k/%02d", i), []byte("concurrent"), 0)
		noErr(t, cerr)
	}
	_, err = b1.Compact(ctx, 25)
	noErr(t, err)

	noErr(t, <-done)
	finalRev, err := b1.CurrentRevision(ctx)
	noErr(t, err)
	noErr(t, b1.Close())

	// Reopen from rewritten kine.zap.log and verify exact state + compact boundary.
	b2, err := Open(ctx, &Config{
		DataDir:    dir,
		NodeID:     "rewrite-node",
		Quorum:     1,
		SyncWrites: true,
	})
	noErr(t, err)
	defer b2.Close()

	rev2, err := b2.CurrentRevision(ctx)
	noErr(t, err)
	expEqual(t, finalRev, rev2)
	expEqual(t, int64(25), b2.store.compactRevision.Load())

	_, kv0, err := b2.Get(ctx, "/k/00", 0, false)
	noErr(t, err)
	expEqual(t, "updated-0", string(kv0.Value))

	_, kv39, err := b2.Get(ctx, "/k/39", 0, false)
	noErr(t, err)
	expEqual(t, "concurrent", string(kv39.Value))
}
