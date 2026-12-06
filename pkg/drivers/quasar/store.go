package quasar

import (
	"bytes"
	"context"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/tidwall/btree"
)

type entry struct {
	term           uint64
	revision       int64
	key            string
	value          []byte
	createRevision int64
	version        int64
	lease          int64
	created        bool
	deleted        bool
	prev           *entry
}

func (e *entry) toKeyValue(keysOnly bool) *server.KeyValue {
	kv := &server.KeyValue{
		Key:            e.key,
		CreateRevision: e.createRevision,
		ModRevision:    e.revision,
		Version:        e.version,
		Lease:          e.lease,
	}
	if !keysOnly && e.value != nil {
		kv.Value = bytes.Clone(e.value)
	}
	return kv
}

func (e *entry) toWALRecord() walRecord {
	return walRecord{
		Type:           msgLogEntry,
		Term:           e.term,
		Revision:       e.revision,
		CreateRevision: e.createRevision,
		Version:        e.version,
		Lease:          e.lease,
		Created:        e.created,
		Deleted:        e.deleted,
		Key:            e.key,
		Value:          bytes.Clone(e.value),
	}
}

type keyString string

func (k keyString) InRange(key, end string) bool {
	return key == "" || (end != "" && string(k) >= key && string(k) < end) || string(k) == key
}

// mvccStore is the local durable MVCC storage engine backed by an append-only
// ZAP binary framed WAL (kine.zap.log) and an in-memory B-tree index.
// minCompactRewriteDelta is the minimum WAL byte growth since the last snapshot
// before Compact triggers a background snapshot rewrite. Every msgCompact is
// already durably appended to kine.zap.log, so skipping multi-MB rewrites on
// routine 5-minute apiserver compactions prevents multi-second fsync stalls.
const minCompactRewriteDelta int64 = 64 << 20 // 64 MiB

type mvccStore struct {
	commitMu          sync.Mutex
	mu                sync.RWMutex
	currentRevision   atomic.Int64
	compactRevision   atomic.Int64
	term              atomic.Uint64
	lastEntryTerm     atomic.Uint64
	stateHash         [32]byte
	lastSnapshotBytes atomic.Int64
	capturingTail     bool
	tailAborted       bool
	tailBuf           []walRecord
	rewriteRunning    atomic.Bool
	rewriteWg         sync.WaitGroup
	closed            atomic.Bool

	log  []*entry
	keys *btree.Map[string, []*entry]
	wal  *zapWAL

	notifyMu sync.Mutex
	notifyCh chan struct{}
}

func openMVCCStore(dir string, syncWrites bool) (*mvccStore, error) {
	s := &mvccStore{
		keys:     btree.NewMap[string, []*entry](0),
		notifyCh: make(chan struct{}),
	}

	wal, err := openWAL(dir, syncWrites, s.replaySnapshot, s.replayRecord)
	if err != nil {
		return nil, err
	}
	s.wal = wal
	s.lastSnapshotBytes.Store(wal.Size())
	return s, nil
}

func (s *mvccStore) Close() error {
	s.closed.Store(true)
	s.rewriteWg.Wait()
	s.commitMu.Lock()
	defer s.commitMu.Unlock()
	if s.wal != nil {
		return s.wal.Close()
	}
	return nil
}

func (s *mvccStore) DbSize() int64 {
	if s.wal != nil {
		return s.wal.Size()
	}
	return 0
}

func (s *mvccStore) CurrentRevision() int64 {
	return s.currentRevision.Load()
}

func (s *mvccStore) Meta() (term uint64, rev int64, lastEntryTerm uint64, compactRev int64) {
	return s.term.Load(), s.currentRevision.Load(), s.lastEntryTerm.Load(), s.compactRevision.Load()
}

func (s *mvccStore) SetTerm(term uint64) {
	for {
		cur := s.term.Load()
		if term <= cur {
			return
		}
		if s.term.CompareAndSwap(cur, term) {
			return
		}
	}
}

func (s *mvccStore) broadcast() {
	s.notifyMu.Lock()
	close(s.notifyCh)
	s.notifyCh = make(chan struct{})
	s.notifyMu.Unlock()
}

func (s *mvccStore) getNotifyCh() <-chan struct{} {
	s.notifyMu.Lock()
	ch := s.notifyCh
	s.notifyMu.Unlock()
	return ch
}

// ── WAL replay (called single-threaded during openWAL) ───────────────────────

func (s *mvccStore) replaySnapshot(snap *snapshotData) error {
	s.loadSnapshotLocked(snap)
	return nil
}

func (s *mvccStore) replayRecord(rec walRecord) error {
	s.SetTerm(rec.Term)
	switch rec.Type {
	case msgLogEntry:
		cur := s.currentRevision.Load()
		if rec.Revision <= cur {
			return nil
		}
		if rec.Revision != cur+1 {
			return fmt.Errorf("non-contiguous revision in WAL: got %d, want %d", rec.Revision, cur+1)
		}
		s.applyEntryLocked(&rec)
		return nil
	case msgCompact:
		if rec.CompactRevision > s.compactRevision.Load() && rec.CompactRevision <= s.currentRevision.Load() {
			s.applyCompactLocked(rec.CompactRevision)
		}
		return nil
	default:
		return fmt.Errorf("unknown WAL record type 0x%02x", rec.Type)
	}
}

func (s *mvccStore) loadSnapshotLocked(snap *snapshotData) {
	s.keys = btree.NewMap[string, []*entry](0)
	s.log = nil
	s.SetTerm(snap.Term)
	s.compactRevision.Store(snap.CompactRevision)
	s.currentRevision.Store(snap.CurrentRevision)
	s.lastEntryTerm.Store(snap.LastEntryTerm)

	for i := range snap.FloorEntries {
		rec := &snap.FloorEntries[i]
		e := recordToEntry(rec)
		hist, _ := s.keys.Get(e.key)
		if len(hist) > 0 {
			e.prev = hist[len(hist)-1]
		}
		s.keys.Set(e.key, append(hist, e))
	}

	s.log = make([]*entry, 0, len(snap.LogEntries))
	for i := range snap.LogEntries {
		rec := &snap.LogEntries[i]
		e := recordToEntry(rec)
		s.log = append(s.log, e)
		hist, _ := s.keys.Get(e.key)
		if len(hist) > 0 {
			e.prev = hist[len(hist)-1]
		}
		s.keys.Set(e.key, append(hist, e))
		if e.revision == snap.CurrentRevision {
			s.lastEntryTerm.Store(e.term)
		}
	}
}

func recordToEntry(rec *walRecord) *entry {
	return &entry{
		term:           rec.Term,
		revision:       rec.Revision,
		key:            rec.Key,
		value:          bytes.Clone(rec.Value),
		createRevision: rec.CreateRevision,
		version:        rec.Version,
		lease:          rec.Lease,
		created:        rec.Created,
		deleted:        rec.Deleted,
	}
}

// ── Write preparation (read-only CAS validation, caller holds node.writeMu) ──

func (s *mvccStore) prepareCreate(term uint64, key string, value []byte, lease int64) (walRecord, int64, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	curRev := s.currentRevision.Load()
	latest := s.latestLocked(key)
	if latest != nil && !latest.deleted {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), server.ErrKeyExists
	}

	nextRev := curRev + 1
	rec := walRecord{
		Type:           msgLogEntry,
		Term:           term,
		Revision:       nextRev,
		CreateRevision: nextRev,
		Version:        1,
		Lease:          lease,
		Created:        true,
		Key:            key,
		Value:          bytes.Clone(value),
	}
	return rec, curRev, s.lastEntryTerm.Load(), nil
}

func (s *mvccStore) prepareUpdate(term uint64, key string, value []byte, revision, lease int64) (walRecord, int64, uint64, *server.KeyValue, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	curRev := s.currentRevision.Load()
	latest := s.latestLocked(key)
	if latest == nil || latest.deleted {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), nil, false
	}
	if latest.revision != revision {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), latest.toKeyValue(false), false
	}

	nextRev := curRev + 1
	rec := walRecord{
		Type:           msgLogEntry,
		Term:           term,
		Revision:       nextRev,
		CreateRevision: latest.createRevision,
		Version:        latest.version + 1,
		Lease:          lease,
		Key:            key,
		Value:          bytes.Clone(value),
	}
	newKV := &server.KeyValue{
		Key:            rec.Key,
		Value:          bytes.Clone(rec.Value),
		CreateRevision: rec.CreateRevision,
		ModRevision:    rec.Revision,
		Version:        rec.Version,
		Lease:          rec.Lease,
	}
	return rec, curRev, s.lastEntryTerm.Load(), newKV, true
}

func (s *mvccStore) prepareDelete(term uint64, key string, revision int64) (walRecord, int64, uint64, *server.KeyValue, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	curRev := s.currentRevision.Load()
	latest := s.latestLocked(key)
	if latest == nil || latest.deleted {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), nil, false
	}
	if revision != 0 && latest.revision != revision {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), latest.toKeyValue(false), false
	}

	nextRev := curRev + 1
	rec := walRecord{
		Type:           msgLogEntry,
		Term:           term,
		Revision:       nextRev,
		CreateRevision: latest.createRevision,
		Version:        latest.version,
		Lease:          latest.lease,
		Deleted:        true,
		Key:            key,
	}
	return rec, curRev, s.lastEntryTerm.Load(), latest.toKeyValue(false), true
}

func (s *mvccStore) prepareCompact(term uint64, targetRev int64) (walRecord, int64, uint64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	curRev := s.currentRevision.Load()
	if targetRev > curRev {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), server.ErrFutureRev
	}
	if targetRev <= s.compactRevision.Load() {
		return walRecord{}, curRev, s.lastEntryTerm.Load(), server.ErrCompacted
	}
	rec := walRecord{
		Type:            msgCompact,
		Term:            term,
		CompactRevision: targetRev,
		Revision:        curRev,
	}
	return rec, curRev, s.lastEntryTerm.Load(), nil
}

// ── Durable commit & replication apply ───────────────────────────────────────

// CommitRecords persists one or more WAL records to kine.zap.log and applies
// them atomically to the in-memory MVCC index. Already-applied revisions are
// skipped idempotently.
func (s *mvccStore) CommitRecords(records ...walRecord) error {
	if len(records) == 0 {
		return nil
	}
	// Serialize durable WAL commits separately from s.mu so concurrent reads,
	// watches, heartbeats, and ReadIndex checks never stall on disk fsync or
	// compaction snapshot rewrites.
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	curRev := s.currentRevision.Load()
	compactRev := s.compactRevision.Load()

	toApply := make([]walRecord, 0, len(records))
	var expectedRev = curRev
	var maxCompactTarget int64

	for i := range records {
		rec := records[i]
		switch rec.Type {
		case msgLogEntry:
			if rec.Revision <= expectedRev {
				continue // idempotent skip
			}
			if rec.Revision != expectedRev+1 {
				return fmt.Errorf("quasar store: non-contiguous revision %d (expected %d)", rec.Revision, expectedRev+1)
			}
			expectedRev = rec.Revision
			toApply = append(toApply, rec)
		case msgCompact:
			if rec.CompactRevision <= compactRev || rec.CompactRevision > expectedRev {
				continue
			}
			compactRev = rec.CompactRevision
			maxCompactTarget = rec.CompactRevision
			toApply = append(toApply, rec)
		}
	}

	if len(toApply) == 0 {
		return nil
	}

	// Durable WAL append + fsync happens without holding s.mu.
	if err := s.wal.Append(toApply...); err != nil {
		return err
	}

	if s.capturingTail {
		s.tailBuf = append(s.tailBuf, toApply...)
	}

	var appliedEntry bool
	s.mu.Lock()
	for i := range toApply {
		rec := &toApply[i]
		s.SetTerm(rec.Term)
		switch rec.Type {
		case msgLogEntry:
			s.applyEntryLocked(rec)
			appliedEntry = true
		case msgCompact:
			s.applyCompactLocked(rec.CompactRevision)
		}
	}
	s.mu.Unlock()

	if appliedEntry {
		s.broadcast()
	}

	if maxCompactTarget > 0 && !s.closed.Load() &&
		s.wal.Size()-s.lastSnapshotBytes.Load() >= minCompactRewriteDelta {
		s.triggerAsyncSnapshotRewrite()
	}
	return nil
}

func (s *mvccStore) triggerAsyncSnapshotRewrite() {
	if !s.rewriteRunning.CompareAndSwap(false, true) {
		return
	}
	s.rewriteWg.Add(1)
	go func() {
		defer s.rewriteWg.Done()
		defer s.rewriteRunning.Store(false)
		_ = s.rewriteCompactedWAL()
	}()
}

// rewriteCompactedWAL stages and fsyncs the compacted snapshot in kine.zap.log.tmp
// WITHOUT holding commitMu or writeMu, then briefly acquires commitMu only to
// append any concurrent tail records and atomically rename kine.zap.log.
func (s *mvccStore) rewriteCompactedWAL() error {
	s.commitMu.Lock()
	if s.closed.Load() {
		s.commitMu.Unlock()
		return nil
	}
	s.mu.RLock()
	snap := s.buildSnapshotLocked()
	s.mu.RUnlock()
	s.tailBuf = nil
	s.tailAborted = false
	s.capturingTail = true
	s.commitMu.Unlock()

	cleanupCapture := func() {
		s.commitMu.Lock()
		s.capturingTail = false
		s.tailBuf = nil
		s.commitMu.Unlock()
	}

	tmpFile, tmpPath, baseBytes, err := s.wal.StageSnapshotTmp(snap)
	if err != nil {
		cleanupCapture()
		return err
	}

	s.commitMu.Lock()
	tail := s.tailBuf
	aborted := s.tailAborted || s.closed.Load()
	s.capturingTail = false
	s.tailBuf = nil
	if aborted {
		s.commitMu.Unlock()
		_ = tmpFile.Close()
		return nil
	}
	newSize, err := s.wal.CommitStagedSnapshot(tmpFile, tmpPath, baseBytes, tail...)
	if err == nil {
		s.lastSnapshotBytes.Store(newSize)
	}
	s.commitMu.Unlock()
	return err
}

// InstallSnapshot atomically persists snap to kine.zap.log and replaces the
// in-memory MVCC index. Used when catching up a peer that fell behind compactRevision.
func (s *mvccStore) InstallSnapshot(snap *snapshotData) error {
	s.commitMu.Lock()
	defer s.commitMu.Unlock()

	if s.capturingTail {
		s.tailAborted = true
		s.tailBuf = nil
	}
	if err := s.wal.RewriteSnapshot(snap); err != nil {
		return err
	}
	s.lastSnapshotBytes.Store(s.wal.Size())
	s.mu.Lock()
	s.loadSnapshotLocked(snap)
	s.mu.Unlock()
	s.broadcast()
	return nil
}

func (s *mvccStore) applyEntryLocked(rec *walRecord) {
	e := recordToEntry(rec)
	s.log = append(s.log, e)
	hist, _ := s.keys.Get(e.key)
	if len(hist) > 0 {
		e.prev = hist[len(hist)-1]
	}
	s.keys.Set(e.key, append(hist, e))
	s.stateHash = computeEntryStateHash(s.stateHash, e.revision, e.term, e.key, e.value, e.deleted)
	s.currentRevision.Store(e.revision)
	s.lastEntryTerm.Store(e.term)
}

func (s *mvccStore) StateHashHex() string {
	s.mu.RLock()
	h := s.stateHash
	s.mu.RUnlock()
	return hex.EncodeToString(h[:])
}

func (s *mvccStore) applyCompactLocked(revision int64) {
	var toRemove []string
	s.keys.Scan(func(key string, hist []*entry) bool {
		floorIdx := -1
		for i, e := range hist {
			if e.revision <= revision {
				floorIdx = i
			} else {
				break
			}
		}
		var newHist []*entry
		if floorIdx < 0 {
			newHist = hist
		} else {
			newHist = hist[floorIdx:]
		}
		// Drop keys whose only remaining entry is a tombstone strictly below the compact boundary.
		if len(newHist) == 0 || (len(newHist) == 1 && newHist[0].deleted && newHist[0].revision < revision) {
			toRemove = append(toRemove, key)
		} else if len(newHist) != len(hist) {
			trimmed := make([]*entry, len(newHist))
			copy(trimmed, newHist)
			if trimmed[0].prev != nil {
				trimmed[0].prev = nil
				trimmed[0].created = !trimmed[0].deleted
			}
			s.keys.Set(key, trimmed)
		}
		return true
	})

	for _, k := range toRemove {
		s.keys.Delete(k)
	}

	idx, err := s.logIndexAfterLocked(revision)
	if err == nil {
		if cut := idx - 1; cut > 0 && cut <= len(s.log) {
			s.log = slices.Delete(s.log, 0, cut)
		}
	}
	s.compactRevision.Store(revision)
}

func (s *mvccStore) buildSnapshotLocked() *snapshotData {
	compactRev := s.compactRevision.Load()
	snap := &snapshotData{
		Term:            s.term.Load(),
		CompactRevision: compactRev,
		CurrentRevision: s.currentRevision.Load(),
		LastEntryTerm:   s.lastEntryTerm.Load(),
	}

	logStartRev := compactRev
	if logStartRev == 0 {
		logStartRev = 1
	}

	// Collect floor entries strictly older than the dense log's start revision.
	if compactRev > 0 {
		s.keys.Scan(func(_ string, hist []*entry) bool {
			for _, e := range hist {
				if e.revision < logStartRev {
					if !e.deleted {
						snap.FloorEntries = append(snap.FloorEntries, e.toWALRecord())
					}
				} else {
					break
				}
			}
			return true
		})
	}

	snap.LogEntries = make([]walRecord, len(s.log))
	for i, e := range s.log {
		snap.LogEntries[i] = e.toWALRecord()
	}
	return snap
}

// SyncPayload constructs either an incremental entry delta or a full snapshot
// to catch up a peer currently at fromRev.
func (s *mvccStore) SyncPayload(fromRev int64, forceSnapshot bool) syncResp {
	s.mu.RLock()
	defer s.mu.RUnlock()

	curRev := s.currentRevision.Load()
	compactRev := s.compactRevision.Load()
	resp := syncResp{
		Term:            s.term.Load(),
		CompactRevision: compactRev,
		CurrentRevision: curRev,
	}

	if forceSnapshot || (compactRev > 0 && fromRev < compactRev) {
		resp.IsSnapshot = true
		resp.Snapshot = s.buildSnapshotLocked()
		return resp
	}

	if fromRev >= curRev {
		return resp
	}

	startIdx, err := s.logIndexAfterLocked(fromRev)
	if err != nil || startIdx < 0 || startIdx > len(s.log) {
		resp.IsSnapshot = true
		resp.Snapshot = s.buildSnapshotLocked()
		return resp
	}

	resp.Entries = make([]walRecord, 0, len(s.log)-startIdx)
	for i := startIdx; i < len(s.log); i++ {
		resp.Entries = append(resp.Entries, s.log[i].toWALRecord())
	}
	return resp
}

// ── MVCC Reads ───────────────────────────────────────────────────────────────

func (s *mvccStore) latestLocked(key string) *entry {
	hist, ok := s.keys.Get(key)
	if !ok || len(hist) == 0 {
		return nil
	}
	return hist[len(hist)-1]
}

func (s *mvccStore) atRevisionLocked(key string, revision int64) *entry {
	hist, ok := s.keys.Get(key)
	if !ok {
		return nil
	}
	var result *entry
	for _, e := range hist {
		if e.revision <= revision {
			result = e
		} else {
			break
		}
	}
	return result
}

func (s *mvccStore) logIndexAfterLocked(rev int64) (int, error) {
	compactRev := s.compactRevision.Load()
	if compactRev != 0 {
		rev -= compactRev - 1
	}
	if rev < 0 {
		return 0, server.ErrCompacted
	}
	return int(rev), nil
}

func (s *mvccStore) List(key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	rev := s.currentRevision.Load()
	if revision > 0 {
		if revision > rev {
			return rev, nil, server.ErrFutureRev
		}
		if revision < s.compactRevision.Load() {
			return rev, nil, server.ErrCompacted
		}
	}

	iter := s.keys.Iter()
	if !iter.Seek(key) {
		return rev, nil, nil
	}

	var kvs []*server.KeyValue
	for {
		k := iter.Key()
		if k == "" {
			if !iter.Next() {
				break
			}
			continue
		}
		if !keyString(k).InRange(key, end) {
			break
		}

		var e *entry
		if revision > 0 {
			e = s.atRevisionLocked(k, revision)
		} else {
			e = s.latestLocked(k)
		}

		if e != nil && !e.deleted {
			kvs = append(kvs, e.toKeyValue(keysOnly))
		}

		if limit > 0 && int64(len(kvs)) >= limit {
			break
		}
		if !iter.Next() {
			break
		}
	}
	return rev, kvs, nil
}

func (s *mvccStore) After(revision int64) (server.EventBatch, int64, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()

	compactRev := s.compactRevision.Load()
	batch := server.EventBatch{CurrentRev: s.currentRevision.Load()}
	if revision > batch.CurrentRev {
		return batch, compactRev, nil
	}
	if revision < compactRev-1 {
		return batch, compactRev, server.ErrCompacted
	}

	idx, err := s.logIndexAfterLocked(revision)
	if err != nil {
		return batch, compactRev, err
	}
	for i := idx; i < len(s.log); i++ {
		e := s.log[i]
		ev := &server.Event{
			Create: e.created,
			Delete: e.deleted,
			KV:     e.toKeyValue(false),
		}
		if e.prev != nil {
			ev.PrevKV = e.prev.toKeyValue(false)
		}
		batch.Events = append(batch.Events, ev)
		batch.CurrentRev = e.revision
	}
	return batch, compactRev, nil
}

func (s *mvccStore) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) server.ListResult {
	var (
		kvc  = make(chan *server.KeyValue, 64)
		errc = make(chan error, 1)
	)
	rev, kvs, err := s.List(key, end, limit, revision, keysOnly)
	if err != nil {
		if !errors.Is(err, context.Canceled) {
			errc <- err
		}
		close(kvc)
		close(errc)
		return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
	}

	go func() {
		defer close(kvc)
		defer close(errc)
		for _, kv := range kvs {
			select {
			case kvc <- kv:
			case <-ctx.Done():
				errc <- ctx.Err()
				return
			}
		}
	}()

	return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: rev}
}
