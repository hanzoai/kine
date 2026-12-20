package quasar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sort"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	bolt "go.etcd.io/bbolt"
	"go.etcd.io/etcd/api/v3/mvccpb"
	clientv3 "go.etcd.io/etcd/client/v3"
	"go.etcd.io/etcd/server/v3/lease/leasepb"
	"google.golang.org/protobuf/proto"
)

const (
	// kine stores Lease as TTL seconds (converted via time.Duration(lease)*time.Second).
	// Clamp translated etcd leases to [minKineLeaseTTLSeconds, maxKineLeaseTTLSeconds]
	// so time.Duration multiplication can never overflow int64 nanoseconds.
	minKineLeaseTTLSeconds int64 = 60
	maxKineLeaseTTLSeconds int64 = 365 * 24 * 3600

	etcdCompactRevKey        = "compact_rev_key"
	kineCompactRevAPIKey     = "compact_rev_key_apiserver"
	etcdLiveMigratePageLimit = 1000
)

// MigratedDataset holds a consistent point-in-time live keyspace extracted from
// an etcd v3 snapshot or live etcd v3 cluster, ready to write into a Quasar WAL.
type MigratedDataset struct {
	CurrentRevision int64
	CompactRevision int64
	Keys            []*server.KeyValue
}

// MigrateReport summarizes a completed etcd -> Quasar migration and parity check.
type MigrateReport struct {
	SourceKeys      int
	TargetKeys      int
	CurrentRevision int64
	CompactRevision int64
	LeasedKeys      int
	SourceSHA256    string
	TargetSHA256    string
	WALPath         string
	WALBytes        int64
	Elapsed         time.Duration
}

// ImportEtcdSnapshot reads an etcd v3 bbolt snapshot (.db), writes an atomic
// Quasar ZAP WAL into outDir preserving exact keys, values, revisions, and
// translated lease TTLs, and verifies 100% key-for-key SHA-256 parity by
// reopening the WAL from disk.
func ImportEtcdSnapshot(snapshotPath, outDir string, overwrite bool) (*MigrateReport, error) {
	start := time.Now()
	ds, err := ReadEtcdSnapshot(snapshotPath)
	if err != nil {
		return nil, err
	}
	walPath, walBytes, err := WriteMigratedDataset(ds, outDir, overwrite)
	if err != nil {
		return nil, err
	}
	report, err := VerifyQuasarParity(ds, outDir)
	if err != nil {
		return nil, err
	}
	report.WALPath = walPath
	report.WALBytes = walBytes
	report.Elapsed = time.Since(start)
	return report, nil
}

// ImportEtcdLive snapshots a live etcd v3 cluster at a single consistent head
// revision, writes an atomic Quasar ZAP WAL into outDir, and verifies 100%
// key-for-key SHA-256 parity by reopening the WAL from disk.
func ImportEtcdLive(ctx context.Context, cfg clientv3.Config, outDir string, overwrite bool) (*MigrateReport, error) {
	start := time.Now()
	ds, err := ReadEtcdLive(ctx, cfg)
	if err != nil {
		return nil, err
	}
	walPath, walBytes, err := WriteMigratedDataset(ds, outDir, overwrite)
	if err != nil {
		return nil, err
	}
	report, err := VerifyQuasarParity(ds, outDir)
	if err != nil {
		return nil, err
	}
	report.WALPath = walPath
	report.WALBytes = walBytes
	report.Elapsed = time.Since(start)
	return report, nil
}

// ReadEtcdSnapshot extracts the exact live MVCC keyspace and head revision from
// an etcd v3 bbolt snapshot file (.db).
func ReadEtcdSnapshot(snapshotPath string) (*MigratedDataset, error) {
	if snapshotPath == "" {
		return nil, errors.New("quasar migrate: snapshot path is required")
	}
	db, err := bolt.Open(snapshotPath, 0o400, &bolt.Options{
		ReadOnly: true,
		Timeout:  5 * time.Second,
	})
	if err != nil {
		return nil, fmt.Errorf("quasar migrate: open etcd snapshot %s: %w", snapshotPath, err)
	}
	defer db.Close()

	live := make(map[string]*server.KeyValue)
	leaseTTLs := make(map[int64]int64)
	var headRev int64

	err = db.View(func(tx *bolt.Tx) error {
		// 1. Read active lease TTLs from "lease" bucket (if present).
		if lb := tx.Bucket([]byte("lease")); lb != nil {
			_ = lb.ForEach(func(k, v []byte) error {
				var lp leasepb.Lease
				if uerr := proto.Unmarshal(v, &lp); uerr == nil {
					ttl := lp.RemainingTTL
					if ttl <= 0 {
						ttl = lp.TTL
					}
					id := lp.ID
					if id == 0 && len(k) == 8 {
						id = int64(binary.BigEndian.Uint64(k))
					}
					if id != 0 {
						leaseTTLs[id] = clampKineLeaseTTL(ttl)
					}
				}
				return nil
			})
		}

		// 2. Check compacted revision metadata in "meta" bucket so headRev never
		// falls below an already-compacted boundary even on an empty keyspace.
		if mb := tx.Bucket([]byte("meta")); mb != nil {
			for _, metaKey := range [][]byte{[]byte("finishedCompactRev"), []byte("scheduledCompactRev")} {
				if mv := mb.Get(metaKey); len(mv) >= 8 {
					if r := int64(binary.BigEndian.Uint64(mv[0:8])); r > headRev {
						headRev = r
					}
				}
			}
		}

		// 3. Replay "key" bucket in monotonic revision order to reconstruct exact live state.
		kb := tx.Bucket([]byte("key"))
		if kb == nil {
			return errors.New("quasar migrate: etcd snapshot missing \"key\" bucket")
		}
		return kb.ForEach(func(k, v []byte) error {
			if len(k) < 17 || k[8] != '_' {
				return nil
			}
			mainRev := int64(binary.BigEndian.Uint64(k[0:8]))
			if mainRev > headRev {
				headRev = mainRev
			}
			var pbKV mvccpb.KeyValue
			if uerr := proto.Unmarshal(v, &pbKV); uerr != nil {
				return fmt.Errorf("quasar migrate: decode mvccpb.KeyValue at rev %d: %w", mainRev, uerr)
			}
			keyStr := string(pbKV.Key)
			if keyStr == "" {
				return nil
			}
			// Etcd marks tombstones with a trailing 't' byte (len == 18).
			if len(k) >= 18 && k[17] == 't' {
				delete(live, keyStr)
				return nil
			}
			modRev := pbKV.ModRevision
			if modRev <= 0 {
				modRev = mainRev
			}
			createRev := pbKV.CreateRevision
			if createRev <= 0 {
				createRev = modRev
			}
			ver := pbKV.Version
			if ver <= 0 {
				ver = 1
			}
			var leaseTTL int64
			if pbKV.Lease != 0 {
				if ttl, ok := leaseTTLs[pbKV.Lease]; ok {
					leaseTTL = ttl
				} else {
					leaseTTL = minKineLeaseTTLSeconds
				}
			}
			live[keyStr] = &server.KeyValue{
				Key:            keyStr,
				Value:          bytes.Clone(pbKV.Value),
				CreateRevision: createRev,
				ModRevision:    modRev,
				Version:        ver,
				Lease:          leaseTTL,
			}
			return nil
		})
	})
	if err != nil {
		return nil, err
	}

	return finalizeDataset(live, headRev), nil
}

// ReadEtcdLive extracts a consistent point-in-time live keyspace from a running
// etcd v3 cluster by anchoring paginated reads at a single head revision.
func ReadEtcdLive(ctx context.Context, cfg clientv3.Config) (*MigratedDataset, error) {
	if len(cfg.Endpoints) == 0 {
		return nil, errors.New("quasar migrate: at least one etcd endpoint is required")
	}
	if cfg.DialTimeout <= 0 {
		cfg.DialTimeout = 5 * time.Second
	}
	cli, err := clientv3.New(cfg)
	if err != nil {
		return nil, fmt.Errorf("quasar migrate: connect etcd: %w", err)
	}
	defer cli.Close()

	// Anchor at a single consistent cluster revision.
	headResp, err := cli.Get(ctx, "\x00", clientv3.WithRange("\x00"), clientv3.WithCountOnly())
	if err != nil {
		return nil, fmt.Errorf("quasar migrate: read etcd head revision: %w", err)
	}
	headRev := headResp.Header.Revision

	live := make(map[string]*server.KeyValue)
	leaseCache := make(map[int64]int64)

	resolveLease := func(id int64) int64 {
		if id == 0 {
			return 0
		}
		if ttl, ok := leaseCache[id]; ok {
			return ttl
		}
		resp, lerr := cli.TimeToLive(ctx, clientv3.LeaseID(id))
		ttl := minKineLeaseTTLSeconds
		if lerr == nil && resp != nil {
			if resp.TTL > 0 {
				ttl = clampKineLeaseTTL(resp.TTL)
			} else if resp.GrantedTTL > 0 {
				ttl = clampKineLeaseTTL(resp.GrantedTTL)
			}
		}
		leaseCache[id] = ttl
		return ttl
	}

	nextKey := "\x00"
	for {
		resp, err := cli.Get(ctx, nextKey,
			clientv3.WithFromKey(),
			clientv3.WithRev(headRev),
			clientv3.WithLimit(etcdLiveMigratePageLimit),
		)
		if err != nil {
			return nil, fmt.Errorf("quasar migrate: range from %q at rev %d: %w", nextKey, headRev, err)
		}
		if len(resp.Kvs) == 0 {
			break
		}
		for _, kv := range resp.Kvs {
			k := string(kv.Key)
			live[k] = &server.KeyValue{
				Key:            k,
				Value:          bytes.Clone(kv.Value),
				CreateRevision: kv.CreateRevision,
				ModRevision:    kv.ModRevision,
				Version:        kv.Version,
				Lease:          resolveLease(kv.Lease),
			}
		}
		if !resp.More {
			break
		}
		lastKey := resp.Kvs[len(resp.Kvs)-1].Key
		nextKey = string(append(bytes.Clone(lastKey), 0))
	}

	return finalizeDataset(live, headRev), nil
}

func clampKineLeaseTTL(ttl int64) int64 {
	if ttl < minKineLeaseTTLSeconds {
		return minKineLeaseTTLSeconds
	}
	if ttl > maxKineLeaseTTLSeconds {
		return maxKineLeaseTTLSeconds
	}
	return ttl
}

func finalizeDataset(live map[string]*server.KeyValue, headRev int64) *MigratedDataset {
	// Translate etcd's apiserver compact_rev_key to kine's compact_rev_key_apiserver
	// convention (see pkg/server/compact.go) so kube-apiserver compaction tracking
	// continues smoothly without colliding with kine's internal key.
	if rawCompact, ok := live[etcdCompactRevKey]; ok {
		if _, hasAPI := live[kineCompactRevAPIKey]; !hasAPI {
			live[kineCompactRevAPIKey] = &server.KeyValue{
				Key:            kineCompactRevAPIKey,
				Value:          server.EncodeVersion(rawCompact.Version, rawCompact.Value),
				CreateRevision: rawCompact.CreateRevision,
				ModRevision:    rawCompact.ModRevision,
				Version:        rawCompact.Version,
				Lease:          0,
			}
		}
		delete(live, etcdCompactRevKey)
	}

	for _, kv := range live {
		if kv.ModRevision > headRev {
			headRev = kv.ModRevision
		}
	}

	// Ensure /registry/health exists so k3s readiness succeeds immediately.
	if _, ok := live[server.HealthKey]; !ok {
		if headRev < 2 {
			headRev = 2
		}
		live[server.HealthKey] = &server.KeyValue{
			Key:            server.HealthKey,
			Value:          []byte(server.HealthVal),
			CreateRevision: headRev,
			ModRevision:    headRev,
			Version:        1,
		}
	}

	keys := make([]*server.KeyValue, 0, len(live))
	for _, kv := range live {
		keys = append(keys, kv)
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].Key < keys[j].Key })

	return &MigratedDataset{
		CurrentRevision: headRev,
		CompactRevision: headRev,
		Keys:            keys,
	}
}

// WriteMigratedDataset writes ds atomically to <outDir>/kine.zap.log as a
// compacted ZAP snapshot frame. When overwrite is false, returns an error if a
// non-empty WAL already exists at outDir.
func WriteMigratedDataset(ds *MigratedDataset, outDir string, overwrite bool) (string, int64, error) {
	if ds == nil {
		return "", 0, errors.New("quasar migrate: nil dataset")
	}
	if outDir == "" {
		return "", 0, errors.New("quasar migrate: outDir is required")
	}
	walPath := filepath.Join(outDir, walFileName)
	if !overwrite {
		if st, err := os.Stat(walPath); err == nil && st.Size() > 0 {
			return "", 0, fmt.Errorf("quasar migrate: %s already exists (%d bytes); pass overwrite=true or use a clean directory", walPath, st.Size())
		}
	}

	floor := make([]walRecord, len(ds.Keys))
	for i, kv := range ds.Keys {
		floor[i] = walRecord{
			Type:           msgLogEntry,
			Term:           1,
			Revision:       kv.ModRevision,
			CreateRevision: kv.CreateRevision,
			Version:        kv.Version,
			Lease:          kv.Lease,
			Created:        kv.Version == 1,
			Key:            kv.Key,
			Value:          bytes.Clone(kv.Value),
		}
	}

	snap := &snapshotData{
		Term:            1,
		CompactRevision: ds.CompactRevision,
		CurrentRevision: ds.CurrentRevision,
		LastEntryTerm:   1,
		FloorEntries:    floor,
	}

	if err := os.MkdirAll(outDir, 0o700); err != nil {
		return "", 0, fmt.Errorf("quasar migrate: mkdir %s: %w", outDir, err)
	}
	wal, err := openWAL(outDir, true, func(*snapshotData) error { return nil }, func(walRecord) error { return nil })
	if err != nil {
		return "", 0, err
	}
	if err := wal.RewriteSnapshot(snap); err != nil {
		_ = wal.Close()
		return "", 0, err
	}
	size := wal.Size()
	if err := wal.Close(); err != nil {
		return "", 0, err
	}
	return walPath, size, nil
}

// VerifyQuasarParity reopens dataDir from disk, verifies full WAL replay, and
// asserts 100% key-for-key (Key, CreateRevision, ModRevision, Version, Lease,
// Value) and canonical dataset SHA-256 parity against expected.
func VerifyQuasarParity(expected *MigratedDataset, dataDir string) (*MigrateReport, error) {
	if expected == nil {
		return nil, errors.New("quasar migrate: nil expected dataset")
	}
	store, err := openMVCCStore(dataDir, true)
	if err != nil {
		return nil, fmt.Errorf("quasar migrate: reopen %s for parity verification: %w", dataDir, err)
	}
	defer store.Close()

	gotRev, gotKVs, err := store.List("", "", 0, 0, false)
	if err != nil {
		return nil, fmt.Errorf("quasar migrate: list reopened store: %w", err)
	}
	gotCompact := store.CompactRevision()
	if gotRev != expected.CurrentRevision {
		return nil, fmt.Errorf("quasar migrate: revision mismatch: got %d, want %d", gotRev, expected.CurrentRevision)
	}
	if gotCompact != expected.CompactRevision {
		return nil, fmt.Errorf("quasar migrate: compact revision mismatch: got %d, want %d", gotCompact, expected.CompactRevision)
	}
	if len(gotKVs) != len(expected.Keys) {
		return nil, fmt.Errorf("quasar migrate: key count mismatch: got %d, want %d", len(gotKVs), len(expected.Keys))
	}

	leasedCount := 0
	for i, want := range expected.Keys {
		got := gotKVs[i]
		if got.Key != want.Key {
			return nil, fmt.Errorf("quasar migrate: key[%d] mismatch: got %q, want %q", i, got.Key, want.Key)
		}
		if got.CreateRevision != want.CreateRevision || got.ModRevision != want.ModRevision || got.Version != want.Version || got.Lease != want.Lease {
			return nil, fmt.Errorf("quasar migrate: metadata mismatch on key %q: got (create=%d mod=%d ver=%d lease=%d), want (create=%d mod=%d ver=%d lease=%d)",
				want.Key, got.CreateRevision, got.ModRevision, got.Version, got.Lease,
				want.CreateRevision, want.ModRevision, want.Version, want.Lease)
		}
		wantSum := sha256.Sum256(want.Value)
		gotSum := sha256.Sum256(got.Value)
		if wantSum != gotSum {
			return nil, fmt.Errorf("quasar migrate: SHA-256 value mismatch on key %q: got %x, want %x", want.Key, gotSum, wantSum)
		}
		if got.Lease > 0 {
			leasedCount++
		}
	}

	srcDigest := datasetSHA256(expected.CurrentRevision, expected.CompactRevision, expected.Keys)
	dstDigest := datasetSHA256(gotRev, gotCompact, gotKVs)
	if srcDigest != dstDigest {
		return nil, fmt.Errorf("quasar migrate: dataset SHA-256 mismatch: got %s, want %s", dstDigest, srcDigest)
	}

	return &MigrateReport{
		SourceKeys:      len(expected.Keys),
		TargetKeys:      len(gotKVs),
		CurrentRevision: gotRev,
		CompactRevision: gotCompact,
		LeasedKeys:      leasedCount,
		SourceSHA256:    srcDigest,
		TargetSHA256:    dstDigest,
		WALPath:         filepath.Join(dataDir, walFileName),
		WALBytes:        store.DbSize(),
	}, nil
}

func datasetSHA256(currentRev, compactRev int64, kvs []*server.KeyValue) string {
	h := sha256.New()
	var buf [8]byte
	putI64 := func(v int64) {
		binary.LittleEndian.PutUint64(buf[:], uint64(v))
		_, _ = h.Write(buf[:])
	}
	putI64(currentRev)
	putI64(compactRev)
	putI64(int64(len(kvs)))
	for _, kv := range kvs {
		putI64(int64(len(kv.Key)))
		_, _ = h.Write([]byte(kv.Key))
		putI64(kv.CreateRevision)
		putI64(kv.ModRevision)
		putI64(kv.Version)
		putI64(kv.Lease)
		valSum := sha256.Sum256(kv.Value)
		_, _ = h.Write(valSum[:])
	}
	return hex.EncodeToString(h.Sum(nil))
}
