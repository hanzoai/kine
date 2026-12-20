package quasar

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/etcd/api/v3/etcdserverpb"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/lease/leasepb"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	zaptransport "zap-proto.io/go/transport"
)

// ── 1. Pure-PQ mTLS 1.3 Enforcement & Classical Downgrade Rejection ──────────

func TestPurePQmTLSDefaultAndClassicalRejection(t *testing.T) {
	tc := startThreeNodeCluster(t)
	ctx := t.Context()

	_, err := tc.nodes[0].Create(ctx, "/pq/check", []byte("pure-pq-ok"), 0)
	noErr(t, err)

	// Every node in the cluster must have negotiated Pure-PQ TLS 1.3 (MLKEM1024 + ML-DSA-65).
	for i, n := range tc.nodes {
		st := n.PeerTLSState()
		if st == nil {
			t.Fatalf("node %s reported nil PeerTLSState", tc.ids[i])
		}
		if err := zaptransport.VerifyPurePQTLSState(st); err != nil {
			t.Fatalf("node %s failed VerifyPurePQTLSState: %v", tc.ids[i], err)
		}
		expEqual(t, uint16(tls.VersionTLS13), st.Version)
		expEqual(t, tls.MLKEM1024, st.CurveID)
		if len(st.PeerCertificates) == 0 || st.PeerCertificates[0].SignatureAlgorithm != x509.MLDSA65 {
			t.Fatalf("node %s peer cert not ML-DSA-65: %+v", tc.ids[i], st.PeerCertificates)
		}
	}

	// A classical TLS 1.3 client (ECDSA P-256 + X25519) MUST be rejected by Quasar peer port.
	classicalCert := genClassicalECDSACert(t)
	classicalClient := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		CurvePreferences:   []tls.CurveID{tls.X25519, tls.CurveP256},
		Certificates:       []tls.Certificate{classicalCert},
		InsecureSkipVerify: true,
	}
	conn, dialErr := tls.DialWithDialer(&net.Dialer{Timeout: 2 * time.Second}, "tcp", tc.addrs[0], classicalClient)
	if dialErr == nil {
		// TLS 1.3 server alert can arrive on first read if handshake appeared complete on client side.
		_ = conn.SetDeadline(time.Now().Add(time.Second))
		_, rerr := conn.Read(make([]byte, 1))
		_ = conn.Close()
		if rerr == nil {
			t.Fatal("expected Quasar Pure-PQ listener to reject classical X25519/ECDSA peer")
		}
	}

	// Configuring Quasar peer TLS with classical ECDSA cert files MUST fail closed with ErrPurePQRequired.
	badPKIDir := t.TempDir()
	caPath, certPath, keyPath := writeClassicalCertFiles(t, badPKIDir)
	_, _, cfgErr := buildPeerPurePQTLS(certPath, keyPath, caPath, false, t.TempDir(), "bad-node", "127.0.0.1:2380", true)
	if !errors.Is(cfgErr, zaptransport.ErrPurePQRequired) {
		t.Fatalf("expected ErrPurePQRequired for classical ECDSA peer certs, got: %v", cfgErr)
	}
}

func TestPurePQCAPinnedThreeNodeCluster(t *testing.T) {
	ids := []string{"pq-1", "pq-2", "pq-3"}
	addrs := []string{freeLocalAddr(t), freeLocalAddr(t), freeLocalAddr(t)}
	peers := make([]PeerInfo, 3)
	for i := range ids {
		peers[i] = PeerInfo{ID: ids[i], Addr: addrs[i]}
	}

	pkiDir := t.TempDir()
	noErr(t, GeneratePurePQPKI(pkiDir, peers, 24*time.Hour))

	peerParam := fmt.Sprintf("%s@%s,%s@%s,%s@%s", ids[0], addrs[0], ids[1], addrs[1], ids[2], addrs[2])
	caFile := filepath.Join(pkiDir, "ca.crt")

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	nodes := make([]*Backend, 3)
	for i := range ids {
		dir := t.TempDir()
		dsn := fmt.Sprintf("%s?node-id=%s&listen=%s&peers=%s&quorum=2&heartbeat-interval=40ms&lease-timeout=200ms&peer-ca=%s&peer-cert=%s&peer-key=%s",
			dir, ids[i], addrs[i], peerParam,
			caFile, filepath.Join(pkiDir, ids[i]+".crt"), filepath.Join(pkiDir, ids[i]+".key"),
		)
		qcfg, err := parseConfig(&drivers.Config{
			Endpoint:       "quasar://" + dsn,
			Scheme:         "quasar",
			DataSourceName: dsn,
		})
		noErr(t, err)
		b, err := Open(ctx, qcfg)
		noErr(t, err)
		nodes[i] = b
		t.Cleanup(func() { _ = b.Close() })
	}

	waitUntil(t, 5*time.Second, "CA-pinned Pure-PQ 3-node cluster reaches quorum", func() bool {
		for _, n := range nodes {
			_, w, q, _, _ := n.ClusterStatus()
			if !q || w != "pq-1" {
				return false
			}
		}
		return true
	})

	// Write via follower forwarding and read linearly from all 3 nodes.
	rev, err := nodes[2].Create(ctx, "/pq-ca/secret", []byte("fips203-fips204"), 0)
	noErr(t, err)
	expEqual(t, int64(1), rev)

	for i, n := range nodes {
		_, kv, err := n.Get(ctx, "/pq-ca/secret", 0, false)
		noErr(t, err)
		if kv == nil || string(kv.Value) != "fips203-fips204" {
			t.Fatalf("node %s got %+v", ids[i], kv)
		}
		st := n.PeerTLSState()
		if err := zaptransport.VerifyPurePQTLSState(st); err != nil {
			t.Fatalf("node %s failed Pure-PQ state check: %v", ids[i], err)
		}
		if len(st.VerifiedChains) == 0 {
			t.Fatalf("node %s expected CA-verified ML-DSA-65 chain, got empty VerifiedChains", ids[i])
		}
	}
}

// ── 2. Fault Injection: Kill 1 of 3 Nodes Mid-Write Storm ────────────────────

func TestThreeNodeKillMidWriteZeroOutage(t *testing.T) {
	tc := startThreeNodeCluster(t)
	ctx := t.Context()

	// Start a watch on surviving follower node-3.
	wctx, wcancel := context.WithCancel(ctx)
	defer wcancel()
	wr := tc.nodes[2].Watch(wctx, 1)
	<-wr.Eventc // initial empty batch

	var seenMu sync.Mutex
	seenKeys := make(map[string]struct{})
	go func() {
		for batch := range wr.Eventc {
			seenMu.Lock()
			for _, ev := range batch.Events {
				if ev.KV != nil {
					seenKeys[ev.KV.Key] = struct{}{}
				}
			}
			seenMu.Unlock()
		}
	}()

	const totalWrites = 30
	committed := make(map[string]string, totalWrites)
	var lastRev int64

	for i := 0; i < totalWrites; i++ {
		if i == 10 {
			// Kill the active writer (node-1) right in the middle of writes!
			tc.killNode(0)
		}
		key := fmt.Sprintf("/storm/key-%02d", i)
		val := fmt.Sprintf("val-%02d", i)

		// Alternate targeting node-2 and node-3 (covering both direct writer and follower forwarding).
		target := tc.nodes[1]
		if i%2 == 1 {
			target = tc.nodes[2]
		}

		// During the brief failover window (~160ms LeaseTimeout), retry transient failover errors
		// just as kube-apiserver does, proving the 2 surviving nodes NEVER get stuck in no-leader.
		var rev int64
		var err error
		deadline := time.Now().Add(3 * time.Second)
		for time.Now().Before(deadline) {
			rev, err = target.Create(ctx, key, []byte(val), 0)
			if err == nil {
				break
			}
			if !errors.Is(err, server.ErrNoLeader) {
				t.Fatalf("unexpected non-failover error on write %d: %v", i, err)
			}
			time.Sleep(25 * time.Millisecond)
		}
		noErr(t, err)
		if rev <= lastRev {
			t.Fatalf("revision did not advance monotonically: prev=%d got=%d", lastRev, rev)
		}
		lastRev = rev
		committed[key] = val
	}

	// Verify both surviving nodes serve all 30 committed keys linearly.
	for _, idx := range []int{1, 2} {
		rev, kvs, err := tc.nodes[idx].List(ctx, "/storm/", "/storm0", 0, 0, false)
		noErr(t, err)
		expEqual(t, lastRev, rev)
		expEqual(t, totalWrites, len(kvs))
	}

	// Verify follower watch observed all 30 events without gaps.
	waitUntil(t, 3*time.Second, "node-3 watch observed all 30 writes across failover", func() bool {
		seenMu.Lock()
		defer seenMu.Unlock()
		return len(seenKeys) == totalWrites
	})

	// Restart killed node-1 and prove full WAL catch-up + exact convergence!
	tc.startNode(0)
	waitUntil(t, 5*time.Second, "restarted node-1 catches up to all 30 writes", func() bool {
		r, _ := tc.nodes[0].CurrentRevision(ctx)
		return r == lastRev
	})
	_, kvs, err := tc.nodes[0].List(ctx, "/storm/", "/storm0", 0, 0, false)
	noErr(t, err)
	expEqual(t, totalWrites, len(kvs))
	for _, kv := range kvs {
		expEqual(t, committed[kv.Key], string(kv.Value))
	}
}

// ── 3. Fault Injection: Slow fsync on Follower & on Active Writer ────────────

func TestThreeNodeSlowFsyncFollowerNoStall(t *testing.T) {
	tc := startThreeNodeCluster(t)
	ctx := t.Context()

	// Induce severe 1.2s fsync latency on follower node-3.
	var slowActive atomic.Bool
	slowActive.Store(true)
	tc.nodes[2].store.wal.setSyncHook(func() error {
		if slowActive.Load() {
			time.Sleep(1200 * time.Millisecond)
		}
		return nil
	})

	// 15 writes on healthy {node-1, node-2} MUST commit quickly without waiting for slow node-3!
	start := time.Now()
	for i := 0; i < 15; i++ {
		target := tc.nodes[i%2]
		_, err := target.Create(ctx, fmt.Sprintf("/slow-follower/%02d", i), []byte("fast-quorum"), 0)
		noErr(t, err)
	}
	elapsed := time.Since(start)
	if elapsed >= 1200*time.Millisecond {
		t.Fatalf("quorum writes stalled on slow follower fsync: elapsed=%s", elapsed)
	}

	// Clear slow fsync on node-3 and verify automatic catch-up convergence.
	slowActive.Store(false)
	tc.nodes[2].store.wal.setSyncHook(nil)
	waitUntil(t, 5*time.Second, "slow follower node-3 catches up to rev 15", func() bool {
		r, _ := tc.nodes[2].CurrentRevision(ctx)
		return r == 15
	})
}

func TestThreeNodeSlowFsyncWriterFastFailover(t *testing.T) {
	tc := startThreeNodeCluster(t)
	ctx := t.Context()

	// Seed initial key on node-1.
	r1, err := tc.nodes[0].Create(ctx, "/slow-writer/init", []byte("ok"), 0)
	noErr(t, err)
	expEqual(t, int64(1), r1)

	// Induce slow fsync (> LeaseTimeout/2 = 80ms) on the active writer node-1!
	var slowWriter atomic.Bool
	slowWriter.Store(true)
	tc.nodes[0].store.wal.setSyncHook(func() error {
		if slowWriter.Load() {
			time.Sleep(250 * time.Millisecond)
		}
		return nil
	})

	// One write triggers slow-disk detection on node-1 -> node-1 marks itself degraded.
	_, err = tc.nodes[0].Create(ctx, "/slow-writer/trigger", []byte("slow"), 0)
	noErr(t, err)

	// Healthy {node-2, node-3} MUST fail over writer duty to healthy node-2!
	waitUntil(t, 3*time.Second, "healthy nodes fail over writer from slow node-1 to node-2", func() bool {
		_, w1, q1, _, _ := tc.nodes[1].ClusterStatus()
		_, w2, q2, _, _ := tc.nodes[2].ClusterStatus()
		return q1 && q2 && w1 == "node-2" && w2 == "node-2"
	})

	// Writes on {node-2, node-3} now commit at full speed without touching slow node-1's disk!
	start := time.Now()
	for i := 0; i < 12; i++ {
		target := tc.nodes[1+(i%2)]
		_, err := target.Create(ctx, fmt.Sprintf("/slow-writer/fast-%02d", i), []byte("healthy-quorum"), 0)
		noErr(t, err)
	}
	elapsed := time.Since(start)
	if elapsed >= 1500*time.Millisecond {
		t.Fatalf("writes after slow-writer failover took too long: %s", elapsed)
	}

	// Recover node-1's disk and verify full convergence to rev 14.
	slowWriter.Store(false)
	tc.nodes[0].store.wal.setSyncHook(nil)
	waitUntil(t, 5*time.Second, "recovered node-1 catches up to rev 14", func() bool {
		r, _ := tc.nodes[0].CurrentRevision(ctx)
		return r == 14
	})
	_, kv, err := tc.nodes[0].Get(ctx, "/slow-writer/fast-11", 0, false)
	noErr(t, err)
	if kv == nil || string(kv.Value) != "healthy-quorum" {
		t.Fatalf("recovered node-1 missing key: %+v", kv)
	}
}

// ── 4. WAL Compaction, Auto-Compaction & Crash-Restart ───────────────────────

func TestWALAutoCompactionBoundsDiskAndSurvivesCrash(t *testing.T) {
	dir := t.TempDir()
	ctx, cancel := context.WithCancel(context.Background())

	b, err := Open(ctx, &Config{
		DataDir:          dir,
		NodeID:           "compact-node",
		Quorum:           1,
		SyncWrites:       true,
		CompactMinRetain: 5,
		MaxWALBytes:      32 * 1024, // 32 KiB ceiling to trigger auto-compaction
	})
	noErr(t, err)
	noErr(t, b.Start(ctx))

	payload := bytes.Repeat([]byte("k8s-manifest-data-"), 200) // ~3.6 KiB per write
	keyRevs := make(map[string]int64)
	for i := 0; i < 10; i++ {
		k := fmt.Sprintf("/registry/configmaps/ns/cm-%02d", i)
		rev, err := b.Create(ctx, k, payload, 0)
		noErr(t, err)
		keyRevs[k] = rev
	}
	// Perform 80 overwrites (building > 280 KiB of history across 10 keys).
	for round := 0; round < 8; round++ {
		for i := 0; i < 10; i++ {
			k := fmt.Sprintf("/registry/configmaps/ns/cm-%02d", i)
			v := append([]byte(fmt.Sprintf("round-%d-", round)), payload...)
			rev, _, ok, err := b.Update(ctx, k, v, keyRevs[k], 0)
			noErr(t, err)
			expEqual(t, true, ok)
			keyRevs[k] = rev
		}
	}
	// Delete 4 keys so compaction reclaims their tombstones too.
	for i := 0; i < 4; i++ {
		k := fmt.Sprintf("/registry/configmaps/ns/cm-%02d", i)
		_, _, ok, err := b.Delete(ctx, k, keyRevs[k])
		noErr(t, err)
		expEqual(t, true, ok)
	}

	// Wait for auto-compaction to trigger and reclaim WAL disk space!
	waitUntil(t, 5*time.Second, "auto-compaction shrinks WAL and advances compactRevision", func() bool {
		return b.store.CompactRevision() > 0 && b.store.DbSize() < 64*1024
	})

	compactedSize := b.store.DbSize()
	compactedRev := b.store.CompactRevision()
	finalRev, err := b.CurrentRevision(ctx)
	noErr(t, err)
	t.Logf("auto-compaction receipt: finalRev=%d compactRev=%d walBytes=%d", finalRev, compactedRev, compactedSize)

	cancel()
	noErr(t, b.Close())

	// Simulate crash mid-write by appending corrupt tail bytes after compacted zstd snapshot.
	walPath := filepath.Join(dir, walFileName)
	f, err := os.OpenFile(walPath, os.O_WRONLY|os.O_APPEND, 0o600)
	noErr(t, err)
	_, err = f.Write([]byte{'Z', 'A', 'P', '1', 1, 1, 0, 0, 50, 0, 0, 0, 1, 2, 3})
	noErr(t, err)
	noErr(t, f.Close())

	// Reopen and verify zero lost live keys and exact revisions.
	b2, err := Open(t.Context(), &Config{
		DataDir:    dir,
		NodeID:     "compact-node",
		Quorum:     1,
		SyncWrites: true,
	})
	noErr(t, err)
	defer b2.Close()

	gotRev, err := b2.CurrentRevision(t.Context())
	noErr(t, err)
	expEqual(t, finalRev, gotRev)
	expEqual(t, compactedRev, b2.store.CompactRevision())

	_, kvs, err := b2.List(t.Context(), "/registry/configmaps/", "/registry/configmaps0", 0, 0, false)
	noErr(t, err)
	expEqual(t, 6, len(kvs))
	for _, kv := range kvs {
		if !bytes.HasPrefix(kv.Value, []byte("round-7-")) {
			t.Fatalf("key %s has unexpected value prefix after compaction+crash recovery", kv.Key)
		}
	}
}

// ── 5. Etcd v3 Snapshot -> Quasar WAL Migration + 100% SHA-256 Parity ────────

func TestEtcdSnapshotToQuasarMigrationParityAndClusterBoot(t *testing.T) {
	snapPath := filepath.Join(t.TempDir(), "etcd-snapshot.db")
	buildSyntheticEtcdSnapshot(t, snapPath)

	outDir := t.TempDir()
	report, err := ImportEtcdSnapshot(snapPath, outDir, false)
	noErr(t, err)

	// Expect:
	// - 4 live keys from snapshot (/registry/pods/default/web-1, /registry/secrets/default/s1,
	//   /registry/events/default/ev1 [leased], compact_rev_key -> compact_rev_key_apiserver)
	// - plus /registry/health ensured automatically = 5 live keys total.
	// - deleted key /registry/pods/default/gone must NOT appear.
	expEqual(t, 5, report.SourceKeys)
	expEqual(t, 5, report.TargetKeys)
	expEqual(t, report.SourceSHA256, report.TargetSHA256)
	expEqual(t, int64(104200), report.CurrentRevision)
	expEqual(t, int64(104200), report.CompactRevision)
	expEqual(t, 1, report.LeasedKeys)
	t.Logf("migration parity receipt: keys=%d rev=%d walBytes=%d sha256=%s",
		report.TargetKeys, report.CurrentRevision, report.WALBytes, report.TargetSHA256)

	// Refusing overwrite on existing WAL protects against accidental clobbering.
	if _, err := ImportEtcdSnapshot(snapPath, outDir, false); err == nil {
		t.Fatal("expected ImportEtcdSnapshot with overwrite=false to reject existing non-empty WAL")
	}

	// Boot a 3-node Pure-PQ Quasar cluster from copies of the migrated WAL!
	walBytes, err := os.ReadFile(filepath.Join(outDir, walFileName))
	noErr(t, err)

	ids := []string{"mig-1", "mig-2", "mig-3"}
	addrs := []string{freeLocalAddr(t), freeLocalAddr(t), freeLocalAddr(t)}
	peers := []PeerInfo{
		{ID: ids[0], Addr: addrs[0]},
		{ID: ids[1], Addr: addrs[1]},
		{ID: ids[2], Addr: addrs[2]},
	}
	ctx := t.Context()
	nodes := make([]*Backend, 3)
	for i := range ids {
		ndir := t.TempDir()
		noErr(t, os.WriteFile(filepath.Join(ndir, walFileName), walBytes, 0o600))
		b, err := Open(ctx, &Config{
			DataDir:           ndir,
			NodeID:            ids[i],
			ListenAddr:        addrs[i],
			AdvertiseAddr:     addrs[i],
			Peers:             peers,
			Quorum:            2,
			HeartbeatInterval: 40 * time.Millisecond,
			LeaseTimeout:      200 * time.Millisecond,
			RPCTimeout:        2 * time.Second,
			SyncWrites:        true,
		})
		noErr(t, err)
		nodes[i] = b
		t.Cleanup(func() { _ = b.Close() })
	}

	waitUntil(t, 5*time.Second, "migrated 3-node cluster reaches quorum", func() bool {
		for _, n := range nodes {
			_, w, q, _, _ := n.ClusterStatus()
			if !q || w != "mig-1" {
				return false
			}
		}
		return true
	})

	// Verify exact migrated metadata, safe lease translation, and tombstone exclusion.
	_, podKV, err := nodes[1].Get(ctx, "/registry/pods/default/web-1", 0, false)
	noErr(t, err)
	expEqual(t, "pod-v3-payload", string(podKV.Value))
	expEqual(t, int64(104100), podKV.CreateRevision)
	expEqual(t, int64(104150), podKV.ModRevision)
	expEqual(t, int64(3), podKV.Version)
	expEqual(t, int64(0), podKV.Lease)

	_, evKV, err := nodes[2].Get(ctx, "/registry/events/default/ev1", 0, false)
	noErr(t, err)
	expEqual(t, int64(3600), evKV.Lease) // Translated from 64-bit etcd LeaseID to 3600s TTL!

	_, goneKV, err := nodes[0].Get(ctx, "/registry/pods/default/gone", 0, false)
	noErr(t, err)
	if goneKV != nil {
		t.Fatalf("expected deleted etcd key to be absent after migration, got %+v", goneKV)
	}

	// Verify compact_rev_key was translated to kine's compact_rev_key_apiserver format.
	_, compactKV, err := nodes[0].Get(ctx, kineCompactRevAPIKey, 0, false)
	noErr(t, err)
	if compactKV == nil {
		t.Fatal("expected compact_rev_key_apiserver after migration")
	}
	ver, val := server.DecodeVersion(compactKV.Value)
	expEqual(t, int64(7), ver)
	expEqual(t, "104100", string(val))

	// New writes MUST advance strictly from 104200 -> 104201 with zero resourceVersion regression!
	newRev, err := nodes[2].Create(ctx, "/registry/pods/default/post-cutover", []byte("quasar-native"), 0)
	noErr(t, err)
	expEqual(t, int64(104201), newRev)

	// Verify prefix range scan ("/registry/" .. "/registry0") returns exact 5 /registry/* keys
	// and WithFromKey range scan (end = "\x00") returns all 6 keys >= "/registry/" (including compact_rev_key_apiserver).
	_, prefixKVs, err := nodes[0].List(ctx, "/registry/", "/registry0", 0, 0, false)
	noErr(t, err)
	expEqual(t, 5, len(prefixKVs))

	_, fromKVs, err := nodes[0].List(ctx, "/registry/", "\x00", 0, 0, false)
	noErr(t, err)
	expEqual(t, 6, len(fromKVs))
}

// ── 6. Full pkg/server (KVServerBridge) MVCC Contract Over Quasar ────────────

func TestServerBridgeMVCCContractOverQuasar(t *testing.T) {
	b, ctx := newSingleNode(t, "")
	noErr(t, b.Start(ctx))
	bridge := server.New(b, "http", time.Second, "3.6.11")

	// Put (create + overwrite)
	putResp, err := bridge.Put(ctx, &etcdserverpb.PutRequest{
		Key:   []byte("/k8s/pods/p1"),
		Value: []byte("v1"),
	})
	noErr(t, err)
	rev1 := putResp.Header.Revision

	putResp2, err := bridge.Put(ctx, &etcdserverpb.PutRequest{
		Key:    []byte("/k8s/pods/p1"),
		Value:  []byte("v2"),
		PrevKv: true,
	})
	noErr(t, err)
	expEqual(t, "v1", string(putResp2.PrevKv.Value))
	rev2 := putResp2.Header.Revision

	// Delete Txn with PrevKv: true MUST return exact deleted value ("v2", ModRevision == rev2)!
	delResp, err := bridge.Txn(ctx, &etcdserverpb.TxnRequest{
		Compare: []*etcdserverpb.Compare{
			{
				Key:         []byte("/k8s/pods/p1"),
				Target:      etcdserverpb.Compare_MOD,
				Result:      etcdserverpb.Compare_EQUAL,
				TargetUnion: &etcdserverpb.Compare_ModRevision{ModRevision: rev2},
			},
		},
		Success: []*etcdserverpb.RequestOp{
			{
				Request: &etcdserverpb.RequestOp_RequestDeleteRange{
					RequestDeleteRange: &etcdserverpb.DeleteRangeRequest{
						Key:    []byte("/k8s/pods/p1"),
						PrevKv: true,
					},
				},
			},
		},
		Failure: []*etcdserverpb.RequestOp{
			{
				Request: &etcdserverpb.RequestOp_RequestRange{
					RequestRange: &etcdserverpb.RangeRequest{Key: []byte("/k8s/pods/p1")},
				},
			},
		},
	})
	noErr(t, err)
	expEqual(t, true, delResp.Succeeded)
	delRange := delResp.Responses[0].GetResponseDeleteRange()
	expEqual(t, int64(1), delRange.Deleted)
	if len(delRange.PrevKvs) != 1 || string(delRange.PrevKvs[0].Value) != "v2" || delRange.PrevKvs[0].ModRevision != rev2 {
		t.Fatalf("Delete Txn PrevKvs mismatch: got %+v, want Value=v2 ModRevision=%d", delRange.PrevKvs, rev2)
	}

	// Status reports non-zero DbSize and emulated etcd version.
	statusResp, err := bridge.Status(ctx, &etcdserverpb.StatusRequest{})
	noErr(t, err)
	if statusResp.DbSize <= 0 {
		t.Fatalf("expected DbSize > 0, got %d", statusResp.DbSize)
	}
	expEqual(t, "3.6.11", statusResp.Version)

	// Compact RPC succeeds at rev1.
	_, err = bridge.Compact(ctx, &etcdserverpb.CompactionRequest{Revision: rev1})
	noErr(t, err)
}

func TestEtcdLiveToQuasarMigrationParity(t *testing.T) {
	src, ctx := newSingleNode(t, "")
	noErr(t, src.Start(ctx))

	for i := 0; i < 15; i++ {
		_, err := src.Create(ctx, fmt.Sprintf("/registry/services/ns/svc-%02d", i), []byte(fmt.Sprintf("svc-body-%02d", i)), 0)
		noErr(t, err)
	}

	ln, err := net.Listen("tcp", "127.0.0.1:0")
	noErr(t, err)
	gs := grpc.NewServer()
	server.New(src, "http", time.Second, "3.6.11").Register(gs)
	go func() { _ = gs.Serve(ln) }()
	t.Cleanup(gs.Stop)

	outDir := t.TempDir()
	report, err := ImportEtcdLive(ctx, clientv3.Config{
		Endpoints:   []string{"http://" + ln.Addr().String()},
		DialTimeout: 3 * time.Second,
	}, outDir, false)
	noErr(t, err)

	expEqual(t, 16, report.SourceKeys) // 15 services + /registry/health
	expEqual(t, 16, report.TargetKeys)
	expEqual(t, report.SourceSHA256, report.TargetSHA256)
	srcRev, err := src.CurrentRevision(ctx)
	noErr(t, err)
	expEqual(t, srcRev, report.CurrentRevision)
}

// ── Test Helpers ─────────────────────────────────────────────────────────────

func buildSyntheticEtcdSnapshot(t *testing.T, path string) {
	t.Helper()
	db, err := bolt.Open(path, 0o600, &bolt.Options{Timeout: 2 * time.Second})
	noErr(t, err)
	defer db.Close()

	const bigLeaseID int64 = 7587857723488936402 // real 64-bit etcd LeaseID that would overflow Duration*Second if not translated

	encodeRevKey := func(mainRev, subRev int64, tombstone bool) []byte {
		n := 17
		if tombstone {
			n = 18
		}
		buf := make([]byte, n)
		binary.BigEndian.PutUint64(buf[0:8], uint64(mainRev))
		buf[8] = '_'
		binary.BigEndian.PutUint64(buf[9:17], uint64(subRev))
		if tombstone {
			buf[17] = 't'
		}
		return buf
	}

	err = db.Update(func(tx *bolt.Tx) error {
		lb, err := tx.CreateBucket([]byte("lease"))
		if err != nil {
			return err
		}
		var leaseKey [8]byte
		binary.BigEndian.PutUint64(leaseKey[:], uint64(bigLeaseID))
		leaseVal, err := proto.Marshal(&leasepb.Lease{
			ID:           bigLeaseID,
			TTL:          3600,
			RemainingTTL: 3600,
		})
		if err != nil {
			return err
		}
		if err := lb.Put(leaseKey[:], leaseVal); err != nil {
			return err
		}

		mb, err := tx.CreateBucket([]byte("meta"))
		if err != nil {
			return err
		}
		if err := mb.Put([]byte("finishedCompactRev"), encodeRevKey(104099, 0, false)); err != nil {
			return err
		}

		kb, err := tx.CreateBucket([]byte("key"))
		if err != nil {
			return err
		}
		putKV := func(mainRev, subRev int64, tombstone bool, kv *mvccpb.KeyValue) error {
			raw, merr := proto.Marshal(kv)
			if merr != nil {
				return merr
			}
			return kb.Put(encodeRevKey(mainRev, subRev, tombstone), raw)
		}

		// Create + update pod key
		if err := putKV(104100, 0, false, &mvccpb.KeyValue{
			Key: []byte("/registry/pods/default/web-1"), Value: []byte("pod-v1"),
			CreateRevision: 104100, ModRevision: 104100, Version: 1,
		}); err != nil {
			return err
		}
		if err := putKV(104150, 0, false, &mvccpb.KeyValue{
			Key: []byte("/registry/pods/default/web-1"), Value: []byte("pod-v3-payload"),
			CreateRevision: 104100, ModRevision: 104150, Version: 3,
		}); err != nil {
			return err
		}
		// Secret key
		if err := putKV(104160, 0, false, &mvccpb.KeyValue{
			Key: []byte("/registry/secrets/default/s1"), Value: []byte{0x00, 0x01, 0xff, 0xfe},
			CreateRevision: 104160, ModRevision: 104160, Version: 1,
		}); err != nil {
			return err
		}
		// Leased event key with 64-bit etcd LeaseID
		if err := putKV(104170, 0, false, &mvccpb.KeyValue{
			Key: []byte("/registry/events/default/ev1"), Value: []byte("event-body"),
			CreateRevision: 104170, ModRevision: 104170, Version: 1, Lease: bigLeaseID,
		}); err != nil {
			return err
		}
		// Key that gets created then deleted (tombstone)
		if err := putKV(104180, 0, false, &mvccpb.KeyValue{
			Key: []byte("/registry/pods/default/gone"), Value: []byte("ephemeral"),
			CreateRevision: 104180, ModRevision: 104180, Version: 1,
		}); err != nil {
			return err
		}
		if err := putKV(104190, 0, true, &mvccpb.KeyValue{
			Key: []byte("/registry/pods/default/gone"),
		}); err != nil {
			return err
		}
		// Etcd apiserver compact_rev_key at head revision 104200
		if err := putKV(104200, 0, false, &mvccpb.KeyValue{
			Key: []byte("compact_rev_key"), Value: []byte("104100"),
			CreateRevision: 100001, ModRevision: 104200, Version: 7,
		}); err != nil {
			return err
		}
		return nil
	})
	noErr(t, err)
}

func genClassicalECDSACert(t *testing.T) tls.Certificate {
	t.Helper()
	priv, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	noErr(t, err)
	tmpl := &x509.Certificate{
		SerialNumber:          big.NewInt(1),
		Subject:               pkix.Name{CommonName: "classical-peer"},
		NotBefore:             time.Now().Add(-time.Hour),
		NotAfter:              time.Now().Add(time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:              []string{"localhost"},
		IPAddresses:           []net.IP{net.ParseIP("127.0.0.1")},
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, priv.Public(), priv)
	noErr(t, err)
	leaf, err := x509.ParseCertificate(der)
	noErr(t, err)
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: priv, Leaf: leaf}
}

func writeClassicalCertFiles(t *testing.T, dir string) (caPath, certPath, keyPath string) {
	t.Helper()
	cert := genClassicalECDSACert(t)
	keyDER, err := x509.MarshalPKCS8PrivateKey(cert.PrivateKey)
	noErr(t, err)
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: cert.Certificate[0]})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	caPath = filepath.Join(dir, "ca.crt")
	certPath = filepath.Join(dir, "peer.crt")
	keyPath = filepath.Join(dir, "peer.key")
	noErr(t, os.WriteFile(caPath, certPEM, 0o644))
	noErr(t, os.WriteFile(certPath, certPEM, 0o644))
	noErr(t, os.WriteFile(keyPath, keyPEM, 0o600))
	return caPath, certPath, keyPath
}
