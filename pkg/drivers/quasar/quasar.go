package quasar

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/broadcaster"
	"github.com/k3s-io/kine/pkg/drivers"
	"github.com/k3s-io/kine/pkg/server"
	"github.com/k3s-io/kine/pkg/ttl"
	"github.com/sirupsen/logrus"
)

func init() {
	drivers.Register("quasar", New)
}

// New constructs a Quasar kine backend from a drivers.Config carrying a
// quasar:// DSN.
func New(ctx context.Context, wg *sync.WaitGroup, cfg *drivers.Config) (bool, server.Backend, error) {
	qcfg, err := parseConfig(cfg)
	if err != nil {
		return false, nil, err
	}

	b, err := Open(ctx, qcfg)
	if err != nil {
		return false, nil, err
	}
	b.chain.registerHTTP()

	if wg != nil {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-ctx.Done()
			logrus.Infof("quasar[%s]: shutting down backend...", qcfg.NodeID)
			if cerr := b.Close(); cerr != nil {
				logrus.Errorf("quasar[%s]: close error: %v", qcfg.NodeID, cerr)
			}
		}()
	}

	logrus.Infof("quasar[%s]: opened backend (dir=%s listen=%s peers=%d quorum=%d)",
		qcfg.NodeID, qcfg.DataDir, qcfg.ListenAddr, len(qcfg.Peers), qcfg.Quorum)

	// Multi-node Quasar clusters enable Kubernetes leader election.
	return qcfg.isClustered(), b, nil
}

// Backend implements kine's server.Backend using durable ZAP binary WAL
// storage and Quasar quorum consensus over native ZAP TCP frames.
type Backend struct {
	cfg         *Config
	store       *mvccStore
	cluster     *quasarCluster
	chain       *chainLedger
	broadcaster broadcaster.Broadcaster

	ctxMu     sync.RWMutex
	ctx       context.Context
	closeOnce sync.Once
	closed    chan struct{}
}

// Compile-time interface check.
var _ server.Backend = (*Backend)(nil)

// Open initializes a Quasar Backend directly from a parsed Config.
func Open(ctx context.Context, cfg *Config) (*Backend, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	store, err := openMVCCStore(cfg.DataDir, cfg.SyncWrites)
	if err != nil {
		return nil, err
	}

	b := &Backend{
		cfg:    cfg,
		store:  store,
		ctx:    ctx,
		closed: make(chan struct{}),
	}

	cluster, err := newQuasarCluster(cfg, store, b)
	if err != nil {
		_ = store.Close()
		return nil, err
	}
	b.cluster = cluster
	b.chain = newChainLedger(b)
	return b, nil
}

// Close shuts down peer networking and flushes/closes kine.zap.log.
func (b *Backend) Close() error {
	var firstErr error
	b.closeOnce.Do(func() {
		close(b.closed)
		if b.cluster != nil {
			if err := b.cluster.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
		if b.store != nil {
			if err := b.store.Close(); err != nil && firstErr == nil {
				firstErr = err
			}
		}
	})
	return firstErr
}

// ClusterStatus exposes current Quasar writer/quorum state for diagnostics and tests.
func (b *Backend) ClusterStatus() (nodeID, writerID string, hasQuorum bool, term uint64, rev int64) {
	hasQuorum, writerID, _, term, _ = b.cluster.clusterRole()
	return b.cfg.NodeID, writerID, hasQuorum, term, b.store.CurrentRevision()
}

// Start waits for cluster quorum (when clustered), seeds /registry/health on
// fresh datastores, and launches the TTL lease expiration worker.
func (b *Backend) Start(ctx context.Context) error {
	b.ctxMu.Lock()
	b.ctx = ctx
	b.ctxMu.Unlock()

	if b.cfg.isClustered() {
		deadline := time.Now().Add(60 * time.Second)
		for {
			b.cluster.probePeers()
			if b.cluster.HasQuorum() {
				break
			}
			if time.Now().After(deadline) {
				return fmt.Errorf("quasar[%s]: quorum (%d) not reached within 60s", b.cfg.NodeID, b.cfg.Quorum)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-b.closed:
				return errors.New("quasar: backend closed")
			case <-time.After(b.cfg.HeartbeatInterval):
			}
		}
	}

	// Seed /registry/health on a brand-new datastore (matching memory/t4 rev=2
	// convention). On restart from an existing WAL, preserve recovered revisions.
	if b.store.CurrentRevision() == 0 {
		rev, err := b.Create(ctx, server.HealthKey, []byte(server.HealthVal), 0)
		if err != nil && !errors.Is(err, server.ErrKeyExists) {
			logrus.Warnf("quasar[%s]: failed to seed health check key: %v", b.cfg.NodeID, err)
		} else if err == nil && rev == 1 {
			if _, _, _, uerr := b.Update(ctx, server.HealthKey, []byte(server.HealthVal), rev, 0); uerr != nil {
				logrus.Warnf("quasar[%s]: failed to update health check key: %v", b.cfg.NodeID, uerr)
			}
		}
	}

	go ttl.Run(ctx, b)
	go b.chain.StartAnchorLoop(ctx)
	return nil
}

func (b *Backend) watchContext() context.Context {
	b.ctxMu.RLock()
	defer b.ctxMu.RUnlock()
	if b.ctx != nil {
		return b.ctx
	}
	return context.Background()
}

// ── server.Backend Read Methods ──────────────────────────────────────────────

func (b *Backend) CurrentRevision(_ context.Context) (int64, error) {
	return b.store.CurrentRevision(), nil
}

func (b *Backend) DbSize(_ context.Context) (int64, error) {
	return b.store.DbSize(), nil
}

func (b *Backend) Get(ctx context.Context, key string, revision int64, keysOnly bool) (int64, *server.KeyValue, error) {
	rev, kvs, err := b.List(ctx, key, "", 1, revision, keysOnly)
	if err != nil {
		return rev, nil, err
	}
	if len(kvs) == 0 {
		return rev, nil, nil
	}
	return rev, kvs[0], nil
}

func (b *Backend) List(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) (int64, []*server.KeyValue, error) {
	if err := b.cluster.ensureLinearizableRead(ctx); err != nil {
		return b.store.CurrentRevision(), nil, err
	}
	if revision > b.store.CurrentRevision() {
		_ = b.cluster.ensureRevision(ctx, revision)
	}
	return b.store.List(key, end, limit, revision, keysOnly)
}

func (b *Backend) ListStream(ctx context.Context, key, end string, limit, revision int64, keysOnly bool) server.ListResult {
	if err := b.cluster.ensureLinearizableRead(ctx); err != nil {
		kvc := make(chan *server.KeyValue)
		errc := make(chan error, 1)
		errc <- err
		close(kvc)
		close(errc)
		return server.ListResult{KVc: kvc, Errorc: errc, CurrentRevision: b.store.CurrentRevision()}
	}
	if revision > b.store.CurrentRevision() {
		_ = b.cluster.ensureRevision(ctx, revision)
	}
	return b.store.ListStream(ctx, key, end, limit, revision, keysOnly)
}

func (b *Backend) Count(ctx context.Context, key, end string, revision int64) (int64, int64, error) {
	rev, kvs, err := b.List(ctx, key, end, 0, revision, true)
	if err != nil {
		return rev, 0, err
	}
	return rev, int64(len(kvs)), nil
}

// ── server.Backend Write Methods (Quasar Quorum Replicated) ──────────────────

func (b *Backend) Create(ctx context.Context, key string, value []byte, lease int64) (int64, error) {
	return b.create(ctx, key, value, lease, true)
}

func (b *Backend) create(ctx context.Context, key string, value []byte, lease int64, allowForward bool) (int64, error) {
	if !b.cfg.isClustered() {
		b.cluster.writeMu.Lock()
		defer b.cluster.writeMu.Unlock()
		rec, curRev, _, err := b.store.prepareCreate(1, key, value, lease)
		if err != nil {
			return curRev, err
		}
		if err := b.store.CommitRecords(rec); err != nil {
			return curRev, err
		}
		return rec.Revision, nil
	}

	maxAttempts := 1
	if allowForward {
		maxAttempts = 6
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		hasQuorum, writerID, writerAddr, _, _ := b.cluster.clusterRole()
		if !hasQuorum {
			b.cluster.probePeers()
			hasQuorum, writerID, writerAddr, _, _ = b.cluster.clusterRole()
			if !hasQuorum {
				return b.store.CurrentRevision(), server.ErrNoLeader
			}
		}

		if writerID != b.cfg.NodeID {
			if !allowForward {
				return b.store.CurrentRevision(), server.ErrNoLeader
			}
			resp, err := b.cluster.forwardWrite(ctx, writerAddr, forwardWriteReq{
				Op:    writeOpCreate,
				Key:   key,
				Value: value,
				Lease: lease,
			})
			if err != nil || resp.ErrCode == errCodeNoLeader {
				if err := b.waitRetry(ctx); err != nil {
					return b.store.CurrentRevision(), err
				}
				continue
			}
			return resp.Rev, codeToError(resp.ErrCode, resp.ErrMsg)
		}

		rev, retry, err := b.writerCreate(ctx, key, value, lease)
		if retry && allowForward {
			if werr := b.waitRetry(ctx); werr != nil {
				return b.store.CurrentRevision(), werr
			}
			continue
		}
		return rev, err
	}
	return b.store.CurrentRevision(), server.ErrNoLeader
}

func (b *Backend) writerCreate(ctx context.Context, key string, value []byte, lease int64) (int64, bool, error) {
	b.cluster.writeMu.Lock()
	defer b.cluster.writeMu.Unlock()

	term, err := b.cluster.ensureWriterSynced(ctx)
	if err != nil {
		return b.store.CurrentRevision(), errors.Is(err, server.ErrNoLeader), err
	}
	rec, prevRev, prevTerm, err := b.store.prepareCreate(term, key, value, lease)
	if err != nil {
		return prevRev, false, err
	}
	if err := b.cluster.replicateToQuorum(ctx, term, prevRev, prevTerm, rec); err != nil {
		return prevRev, errors.Is(err, server.ErrNoLeader), err
	}
	if err := b.store.CommitRecords(rec); err != nil {
		return prevRev, false, err
	}
	return rec.Revision, false, nil
}

func (b *Backend) Update(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, error) {
	return b.update(ctx, key, value, revision, lease, true)
}

func (b *Backend) update(ctx context.Context, key string, value []byte, revision, lease int64, allowForward bool) (int64, *server.KeyValue, bool, error) {
	if !b.cfg.isClustered() {
		b.cluster.writeMu.Lock()
		defer b.cluster.writeMu.Unlock()
		rec, curRev, _, kv, ok := b.store.prepareUpdate(1, key, value, revision, lease)
		if !ok {
			return curRev, kv, false, nil
		}
		if err := b.store.CommitRecords(rec); err != nil {
			return curRev, nil, false, err
		}
		return rec.Revision, kv, true, nil
	}

	maxAttempts := 1
	if allowForward {
		maxAttempts = 6
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		hasQuorum, writerID, writerAddr, _, _ := b.cluster.clusterRole()
		if !hasQuorum {
			b.cluster.probePeers()
			hasQuorum, writerID, writerAddr, _, _ = b.cluster.clusterRole()
			if !hasQuorum {
				return b.store.CurrentRevision(), nil, false, server.ErrNoLeader
			}
		}

		if writerID != b.cfg.NodeID {
			if !allowForward {
				return b.store.CurrentRevision(), nil, false, server.ErrNoLeader
			}
			resp, err := b.cluster.forwardWrite(ctx, writerAddr, forwardWriteReq{
				Op:       writeOpUpdate,
				Key:      key,
				Value:    value,
				Revision: revision,
				Lease:    lease,
			})
			if err != nil || resp.ErrCode == errCodeNoLeader {
				if err := b.waitRetry(ctx); err != nil {
					return b.store.CurrentRevision(), nil, false, err
				}
				continue
			}
			return resp.Rev, resp.KV, resp.OK, codeToError(resp.ErrCode, resp.ErrMsg)
		}

		rev, kv, ok, retry, err := b.writerUpdate(ctx, key, value, revision, lease)
		if retry && allowForward {
			if werr := b.waitRetry(ctx); werr != nil {
				return b.store.CurrentRevision(), nil, false, werr
			}
			continue
		}
		return rev, kv, ok, err
	}
	return b.store.CurrentRevision(), nil, false, server.ErrNoLeader
}

func (b *Backend) writerUpdate(ctx context.Context, key string, value []byte, revision, lease int64) (int64, *server.KeyValue, bool, bool, error) {
	b.cluster.writeMu.Lock()
	defer b.cluster.writeMu.Unlock()

	term, err := b.cluster.ensureWriterSynced(ctx)
	if err != nil {
		return b.store.CurrentRevision(), nil, false, errors.Is(err, server.ErrNoLeader), err
	}
	rec, prevRev, prevTerm, kv, ok := b.store.prepareUpdate(term, key, value, revision, lease)
	if !ok {
		return prevRev, kv, false, false, nil
	}
	if err := b.cluster.replicateToQuorum(ctx, term, prevRev, prevTerm, rec); err != nil {
		return prevRev, nil, false, errors.Is(err, server.ErrNoLeader), err
	}
	if err := b.store.CommitRecords(rec); err != nil {
		return prevRev, nil, false, false, err
	}
	return rec.Revision, kv, true, false, nil
}

func (b *Backend) Delete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, error) {
	return b.delete(ctx, key, revision, true)
}

func (b *Backend) delete(ctx context.Context, key string, revision int64, allowForward bool) (int64, *server.KeyValue, bool, error) {
	if !b.cfg.isClustered() {
		b.cluster.writeMu.Lock()
		defer b.cluster.writeMu.Unlock()
		rec, curRev, _, kv, ok := b.store.prepareDelete(1, key, revision)
		if !ok {
			return curRev, kv, false, nil
		}
		if err := b.store.CommitRecords(rec); err != nil {
			return curRev, nil, false, err
		}
		return rec.Revision, kv, true, nil
	}

	maxAttempts := 1
	if allowForward {
		maxAttempts = 6
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		hasQuorum, writerID, writerAddr, _, _ := b.cluster.clusterRole()
		if !hasQuorum {
			b.cluster.probePeers()
			hasQuorum, writerID, writerAddr, _, _ = b.cluster.clusterRole()
			if !hasQuorum {
				return b.store.CurrentRevision(), nil, false, server.ErrNoLeader
			}
		}

		if writerID != b.cfg.NodeID {
			if !allowForward {
				return b.store.CurrentRevision(), nil, false, server.ErrNoLeader
			}
			resp, err := b.cluster.forwardWrite(ctx, writerAddr, forwardWriteReq{
				Op:       writeOpDelete,
				Key:      key,
				Revision: revision,
			})
			if err != nil || resp.ErrCode == errCodeNoLeader {
				if err := b.waitRetry(ctx); err != nil {
					return b.store.CurrentRevision(), nil, false, err
				}
				continue
			}
			return resp.Rev, resp.KV, resp.OK, codeToError(resp.ErrCode, resp.ErrMsg)
		}

		rev, kv, ok, retry, err := b.writerDelete(ctx, key, revision)
		if retry && allowForward {
			if werr := b.waitRetry(ctx); werr != nil {
				return b.store.CurrentRevision(), nil, false, werr
			}
			continue
		}
		return rev, kv, ok, err
	}
	return b.store.CurrentRevision(), nil, false, server.ErrNoLeader
}

func (b *Backend) writerDelete(ctx context.Context, key string, revision int64) (int64, *server.KeyValue, bool, bool, error) {
	b.cluster.writeMu.Lock()
	defer b.cluster.writeMu.Unlock()

	term, err := b.cluster.ensureWriterSynced(ctx)
	if err != nil {
		return b.store.CurrentRevision(), nil, false, errors.Is(err, server.ErrNoLeader), err
	}
	rec, prevRev, prevTerm, kv, ok := b.store.prepareDelete(term, key, revision)
	if !ok {
		return prevRev, kv, false, false, nil
	}
	if err := b.cluster.replicateToQuorum(ctx, term, prevRev, prevTerm, rec); err != nil {
		return prevRev, nil, false, errors.Is(err, server.ErrNoLeader), err
	}
	if err := b.store.CommitRecords(rec); err != nil {
		return prevRev, nil, false, false, err
	}
	return rec.Revision, kv, true, false, nil
}

func (b *Backend) Compact(ctx context.Context, revision int64) (int64, error) {
	return b.compact(ctx, revision, true)
}

func (b *Backend) compact(ctx context.Context, revision int64, allowForward bool) (int64, error) {
	if !b.cfg.isClustered() {
		b.cluster.writeMu.Lock()
		defer b.cluster.writeMu.Unlock()
		rec, curRev, _, err := b.store.prepareCompact(1, revision)
		if err != nil {
			return 0, err
		}
		if err := b.store.CommitRecords(rec); err != nil {
			return 0, err
		}
		return curRev, nil
	}

	maxAttempts := 1
	if allowForward {
		maxAttempts = 6
	}
	for attempt := 0; attempt < maxAttempts; attempt++ {
		hasQuorum, writerID, writerAddr, _, _ := b.cluster.clusterRole()
		if !hasQuorum {
			b.cluster.probePeers()
			hasQuorum, writerID, writerAddr, _, _ = b.cluster.clusterRole()
			if !hasQuorum {
				return 0, server.ErrNoLeader
			}
		}

		if writerID != b.cfg.NodeID {
			if !allowForward {
				return 0, server.ErrNoLeader
			}
			resp, err := b.cluster.forwardWrite(ctx, writerAddr, forwardWriteReq{
				Op:       writeOpCompact,
				Revision: revision,
			})
			if err != nil || resp.ErrCode == errCodeNoLeader {
				if err := b.waitRetry(ctx); err != nil {
					return 0, err
				}
				continue
			}
			return resp.Rev, codeToError(resp.ErrCode, resp.ErrMsg)
		}

		rev, retry, err := b.writerCompact(ctx, revision)
		if retry && allowForward {
			if werr := b.waitRetry(ctx); werr != nil {
				return 0, werr
			}
			continue
		}
		return rev, err
	}
	return 0, server.ErrNoLeader
}

func (b *Backend) writerCompact(ctx context.Context, revision int64) (int64, bool, error) {
	b.cluster.writeMu.Lock()
	defer b.cluster.writeMu.Unlock()

	term, err := b.cluster.ensureWriterSynced(ctx)
	if err != nil {
		return 0, errors.Is(err, server.ErrNoLeader), err
	}
	rec, curRev, prevTerm, err := b.store.prepareCompact(term, revision)
	if err != nil {
		return 0, false, err
	}
	if err := b.cluster.replicateToQuorum(ctx, term, curRev, prevTerm, rec); err != nil {
		return 0, errors.Is(err, server.ErrNoLeader), err
	}
	if err := b.store.CommitRecords(rec); err != nil {
		return 0, false, err
	}
	return curRev, false, nil
}

func (b *Backend) waitRetry(ctx context.Context) error {
	delay := b.cfg.HeartbeatInterval
	if delay > 200*time.Millisecond {
		delay = 200 * time.Millisecond
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.closed:
		return server.ErrNoLeader
	case <-time.After(delay):
		b.cluster.probePeers()
		return nil
	}
}

// ── Watch ────────────────────────────────────────────────────────────────────

func (b *Backend) Watch(ctx context.Context, revision int64) server.WatchResult {
	ctx, cancel := context.WithCancel(ctx)
	readChan := b.broadcaster.Watch(ctx, b.startWatch)

	result := make(chan server.EventBatch, 100)
	errc := make(chan error, 1)
	wr := server.WatchResult{Eventc: result, Errorc: errc}

	// On followers, ensure local WAL is caught up when watching from latest (0)
	// or from a revision ahead of the local replica so K8s cacher / WatchList
	// never hits "Too large resource version" or stalls waiting for bookmarks.
	if b.cfg.isClustered() && (revision == 0 || revision > b.store.CurrentRevision()) {
		_ = b.cluster.ensureLinearizableRead(ctx)
	}

	var batch server.EventBatch
	var compactRev int64
	var err error

	if revision == 0 {
		wr.CurrentRevision = b.store.CurrentRevision()
		batch.CurrentRev = wr.CurrentRevision
	} else {
		// Include the requested revision in the initial batch (After is exclusive).
		batch, compactRev, err = b.store.After(revision - 1)
		wr.CurrentRevision = batch.CurrentRev
	}

	if err != nil {
		if !errors.Is(err, context.Canceled) {
			if errors.Is(err, server.ErrCompacted) {
				wr.CompactRevision = compactRev
			} else {
				errc <- server.ErrGRPCUnhealthy
			}
		}
		cancel()
	}

	result <- batch

	rev := wr.CurrentRevision
	go func() {
		defer cancel()
		defer close(result)
		for i := range readChan {
			select {
			case result <- i.After(rev):
			case <-ctx.Done():
				return
			}
		}
	}()

	return wr
}

func (b *Backend) startWatch() (chan server.EventBatch, error) {
	events := make(chan server.EventBatch)
	wctx := b.watchContext()
	polledRevision := b.store.CurrentRevision()

	go func() {
		defer close(events)
		for {
			notifyCh := b.store.getNotifyCh()
			if b.store.CurrentRevision() <= polledRevision {
				select {
				case <-notifyCh:
				case <-wctx.Done():
					return
				case <-b.closed:
					return
				}
			}

			batch, compactRev, err := b.store.After(polledRevision)
			if err != nil {
				if errors.Is(err, server.ErrCompacted) {
					if compactRev > 0 {
						polledRevision = compactRev - 1
					} else {
						polledRevision = b.store.CurrentRevision()
					}
					continue
				}
				logrus.Errorf("quasar[%s]: watch after(%d) failed: %v", b.cfg.NodeID, polledRevision, err)
				continue
			}

			if batch.CurrentRev > polledRevision {
				polledRevision = batch.CurrentRev
				select {
				case events <- batch:
				case <-wctx.Done():
					return
				case <-b.closed:
					return
				}
			}
		}
	}()

	return events, nil
}
