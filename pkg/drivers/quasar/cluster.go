package quasar

import (
	"context"
	"errors"
	"sort"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/server"
	"github.com/sirupsen/logrus"
)

type peerState struct {
	id              string
	addr            string
	lastSeen        time.Time
	term            uint64
	revision        int64
	lastEntryTerm   uint64
	compactRevision int64
}

// quasarCluster implements Quasar deterministic writer-pinning, Snowman-style
// monotonic term/epoch fencing, 2/3 quorum replication over native ZAP TCP
// frames, transparent follower write forwarding, ReadIndex linearizable reads,
// and automatic delta/snapshot catch-up for lagging or rejoining peers.
type quasarCluster struct {
	cfg       *Config
	store     *mvccStore
	transport *zapTransport
	backend   *Backend // used to dispatch forwarded writes

	writeMu    sync.Mutex
	syncMu     sync.Mutex
	probeMu    sync.Mutex
	probeDone  chan struct{}
	peerRepSem map[string]chan struct{}

	mu               sync.RWMutex
	term             uint64
	alive            map[string]peerState
	peerFail         map[string]time.Time
	peerProbing      map[string]bool
	currentWriter    string
	writerSyncedTerm uint64

	stopCh   chan struct{}
	stopOnce sync.Once
	wg       sync.WaitGroup
}

func newQuasarCluster(cfg *Config, store *mvccStore, backend *Backend) (*quasarCluster, error) {
	term, rev, lastTerm, compactRev := store.Meta()
	now := time.Now()
	peerRepSem := make(map[string]chan struct{}, len(cfg.Peers))
	for _, p := range cfg.remotePeers() {
		peerRepSem[p.ID] = make(chan struct{}, 1)
	}
	c := &quasarCluster{
		cfg:        cfg,
		store:      store,
		backend:    backend,
		peerRepSem:  peerRepSem,
		term:        term,
		peerFail:    make(map[string]time.Time),
		peerProbing: make(map[string]bool),
		alive: map[string]peerState{
			cfg.NodeID: {
				id:              cfg.NodeID,
				addr:            cfg.AdvertiseAddr,
				lastSeen:        now,
				term:            term,
				revision:        rev,
				lastEntryTerm:   lastTerm,
				compactRevision: compactRev,
			},
		},
		stopCh: make(chan struct{}),
	}

	if cfg.isClustered() {
		tr, err := newZAPTransport(cfg.ListenAddr, cfg.ServerTLS, cfg.ClientTLS, cfg.RPCTimeout, c.handleFrame)
		if err != nil {
			return nil, err
		}
		c.transport = tr
		// If ListenAddr used port 0 (e.g. 127.0.0.1:0 in tests), update AdvertiseAddr if it was empty.
		if c.cfg.AdvertiseAddr == "" {
			c.cfg.AdvertiseAddr = tr.Addr()
		}
		c.wg.Add(1)
		go c.heartbeatLoop()
	}

	return c, nil
}

func (c *quasarCluster) Close() error {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	c.wg.Wait()
	if c.transport != nil {
		return c.transport.Close()
	}
	return nil
}

// ── Membership, Deterministic Writer-Pinning & Quorum Fencing ────────────────

func (c *quasarCluster) updateSelfAliveLocked() {
	term, rev, lastTerm, compactRev := c.store.Meta()
	if term > c.term {
		c.term = term
	}
	c.alive[c.cfg.NodeID] = peerState{
		id:              c.cfg.NodeID,
		addr:            c.cfg.AdvertiseAddr,
		lastSeen:        time.Now(),
		term:            c.term,
		revision:        rev,
		lastEntryTerm:   lastTerm,
		compactRevision: compactRev,
	}
}

func (c *quasarCluster) clusterRole() (hasQuorum bool, writerID string, writerAddr string, term uint64, aliveCount int) {
	if !c.cfg.isClustered() {
		t, _, _, _ := c.store.Meta()
		return true, c.cfg.NodeID, "", t, 1
	}

	c.mu.RLock()
	defer c.mu.RUnlock()

	now := time.Now()
	ids := make([]string, 0, len(c.alive))
	for id, st := range c.alive {
		if id == c.cfg.NodeID || now.Sub(st.lastSeen) <= c.cfg.LeaseTimeout {
			ids = append(ids, id)
		}
	}
	if len(ids) == 0 {
		ids = append(ids, c.cfg.NodeID)
	}
	sort.Strings(ids)
	writerID = ids[0]
	if st, ok := c.alive[writerID]; ok && st.addr != "" {
		writerAddr = st.addr
	} else if addr, ok := c.cfg.peerAddr(writerID); ok {
		writerAddr = addr
	}
	return len(ids) >= c.cfg.Quorum, writerID, writerAddr, c.term, len(ids)
}

// WriterID returns the currently pinned Quasar writer NodeID.
func (c *quasarCluster) WriterID() string {
	_, w, _, _, _ := c.clusterRole()
	return w
}

// HasQuorum reports whether this node currently sees >= Quorum alive peers.
func (c *quasarCluster) HasQuorum() bool {
	ok, _, _, _, _ := c.clusterRole()
	return ok
}

func (c *quasarCluster) ingestHeartbeat(msg heartbeatMsg) {
	if msg.NodeID == "" || msg.NodeID == c.cfg.NodeID {
		return
	}
	addr := msg.Addr
	if addr == "" {
		addr, _ = c.cfg.peerAddr(msg.NodeID)
	}
	c.mu.Lock()
	if msg.Term > c.term {
		c.term = msg.Term
		c.store.SetTerm(msg.Term)
	}
	c.alive[msg.NodeID] = peerState{
		id:              msg.NodeID,
		addr:            addr,
		lastSeen:        time.Now(),
		term:            msg.Term,
		revision:        msg.Revision,
		lastEntryTerm:   msg.LastEntryTerm,
		compactRevision: msg.CompactRevision,
	}
	delete(c.peerFail, msg.NodeID)
	c.mu.Unlock()
}

func (c *quasarCluster) heartbeatLoop() {
	defer c.wg.Done()

	// Run an immediate probe so cluster discovery & catch-up happen immediately on boot.
	c.probePeers()

	ticker := time.NewTicker(c.cfg.HeartbeatInterval)
	defer ticker.Stop()

	for {
		select {
		case <-c.stopCh:
			return
		case <-ticker.C:
			c.probePeers()
		}
	}
}

func (c *quasarCluster) isPeerAlive(id string) bool {
	c.mu.RLock()
	st, ok := c.alive[id]
	c.mu.RUnlock()
	return ok && time.Since(st.lastSeen) <= c.cfg.LeaseTimeout
}

func (c *quasarCluster) markPeerFailed(id string) {
	c.mu.Lock()
	c.peerFail[id] = time.Now()
	c.mu.Unlock()
}

func (c *quasarCluster) clearPeerFailed(id string) {
	c.mu.Lock()
	delete(c.peerFail, id)
	c.mu.Unlock()
}

func (c *quasarCluster) isPeerFailing(id string) bool {
	c.mu.RLock()
	failAt, failed := c.peerFail[id]
	st, ok := c.alive[id]
	c.mu.RUnlock()
	if !failed {
		return false
	}
	if !ok {
		return true
	}
	return !st.lastSeen.After(failAt)
}

func (c *quasarCluster) probePeers() {
	// Single-flight deduplication so bursts of failing reads/writes do not launch
	// dozens of concurrent heartbeat probes and catch-up syncs.
	c.probeMu.Lock()
	if c.probeDone != nil {
		done := c.probeDone
		c.probeMu.Unlock()
		<-done
		return
	}
	done := make(chan struct{})
	c.probeDone = done
	c.probeMu.Unlock()
	defer func() {
		c.probeMu.Lock()
		c.probeDone = nil
		close(done)
		c.probeMu.Unlock()
	}()

	c.mu.Lock()
	c.updateSelfAliveLocked()
	localTerm := c.term
	_, localRev, localLastTerm, localCompact := c.store.Meta()
	writer := c.currentWriter
	aliveCnt := uint32(len(c.alive))
	c.mu.Unlock()

	reqMsg := heartbeatMsg{
		NodeID:          c.cfg.NodeID,
		Addr:            c.cfg.AdvertiseAddr,
		Term:            localTerm,
		Revision:        localRev,
		LastEntryTerm:   localLastTerm,
		CompactRevision: localCompact,
		WriterID:        writer,
		AliveCount:      aliveCnt,
	}
	payload := encodeHeartbeat(&reqMsg)

	remotes := c.cfg.remotePeers()
	var wg sync.WaitGroup
	// Bound per-peer probe timeout well below LeaseTimeout so a single unreachable
	// peer never stalls heartbeatLoop long enough to expire healthy peer leases.
	probeTimeout := c.cfg.HeartbeatInterval * 4
	if maxProbe := c.cfg.LeaseTimeout / 3; maxProbe > 0 && probeTimeout > maxProbe {
		probeTimeout = maxProbe
	}
	if probeTimeout > c.cfg.RPCTimeout {
		probeTimeout = c.cfg.RPCTimeout
	}
	if probeTimeout < 100*time.Millisecond {
		probeTimeout = 100 * time.Millisecond
		if c.cfg.LeaseTimeout > 0 && probeTimeout > c.cfg.LeaseTimeout {
			probeTimeout = c.cfg.LeaseTimeout
		}
	}

	// Separate healthy/unknown peers from already-failing peers so a single hung
	// peer (e.g. TCP accept with no reply) never blocks probePeers(), ReadIndex,
	// or follower catch-up for probeTimeout on every tick.
	bgFailTimeout := probeTimeout
	if bgFailTimeout > 500*time.Millisecond {
		bgFailTimeout = 500 * time.Millisecond
	}
	var syncPeers []PeerInfo
	var bgPeers []PeerInfo
	for _, p := range remotes {
		if c.isPeerFailing(p.ID) {
			bgPeers = append(bgPeers, p)
		} else {
			syncPeers = append(syncPeers, p)
		}
	}
	// If we do not have enough healthy peers to satisfy quorum, probe all peers
	// synchronously so recovery is observed immediately.
	if len(syncPeers)+1 < c.cfg.Quorum {
		syncPeers = remotes
		bgPeers = nil
	}

	probeOne := func(peer PeerInfo, timeout time.Duration) {
		ctx, cancel := context.WithTimeout(context.Background(), timeout)
		defer cancel()
		respFrame, err := c.transport.Call(ctx, peer.Addr, msgHeartbeatReq, payload)
		if err != nil || respFrame.Type != msgHeartbeatResp {
			c.markPeerFailed(peer.ID)
			return
		}
		resp, err := decodeHeartbeat(respFrame.Payload)
		if err != nil {
			c.markPeerFailed(peer.ID)
			return
		}
		if resp.Addr == "" {
			resp.Addr = peer.Addr
		}
		c.ingestHeartbeat(resp)
	}

	// Launch background recovery probes for already-failing peers (deduplicated per peer).
	for _, p := range bgPeers {
		c.mu.Lock()
		if c.peerProbing[p.ID] {
			c.mu.Unlock()
			continue
		}
		c.peerProbing[p.ID] = true
		c.mu.Unlock()
		c.wg.Add(1)
		go func(peer PeerInfo) {
			defer c.wg.Done()
			defer func() {
				c.mu.Lock()
				delete(c.peerProbing, peer.ID)
				c.mu.Unlock()
			}()
			probeOne(peer, bgFailTimeout)
		}(p)
	}

	for _, p := range syncPeers {
		wg.Add(1)
		go func(peer PeerInfo) {
			defer wg.Done()
			probeOne(peer, probeTimeout)
		}(p)
	}
	wg.Wait()

	// Recompute deterministic writer and check if catch-up is needed.
	c.mu.Lock()
	c.updateSelfAliveLocked()
	now := time.Now()
	var aliveIDs []string
	var maxTerm uint64 = c.term
	var bestPeer *peerState

	_, curRev, curLastTerm, _ := c.store.Meta()
	for id, st := range c.alive {
		if id != c.cfg.NodeID && now.Sub(st.lastSeen) > c.cfg.LeaseTimeout {
			continue
		}
		aliveIDs = append(aliveIDs, id)
		if st.term > maxTerm {
			maxTerm = st.term
		}
		if id != c.cfg.NodeID {
			ahead := st.revision > curRev ||
				(st.revision == curRev && st.term > c.term && st.lastEntryTerm != curLastTerm)
			if ahead {
				if bestPeer == nil || st.revision > bestPeer.revision || (st.revision == bestPeer.revision && st.term > bestPeer.term) {
					cp := st
					bestPeer = &cp
				}
			}
		}
	}
	sort.Strings(aliveIDs)
	newWriter := c.cfg.NodeID
	if len(aliveIDs) > 0 {
		newWriter = aliveIDs[0]
	}
	if newWriter != c.currentWriter {
		logrus.Infof("quasar[%s]: writer changed %q -> %q (alive=%v quorum=%d)",
			c.cfg.NodeID, c.currentWriter, newWriter, aliveIDs, c.cfg.Quorum)
		c.currentWriter = newWriter
		if newWriter == c.cfg.NodeID && len(aliveIDs) >= c.cfg.Quorum {
			c.term = maxTerm + 1
			c.store.SetTerm(c.term)
			c.writerSyncedTerm = 0
		}
	}
	c.mu.Unlock()

	if bestPeer != nil {
		ctx, cancel := context.WithTimeout(context.Background(), c.cfg.RPCTimeout)
		forceSnap := bestPeer.revision == curRev && bestPeer.lastEntryTerm != curLastTerm
		if err := c.catchUpFrom(ctx, bestPeer.addr, bestPeer.revision, forceSnap); err != nil {
			logrus.Debugf("quasar[%s]: background catch-up from %s failed: %v", c.cfg.NodeID, bestPeer.id, err)
		}
		cancel()
	}
}

// catchUpFrom pulls missing entries (or a full snapshot if behind compactRevision
// or diverged) from peerAddr and persists them locally.
func (c *quasarCluster) catchUpFrom(ctx context.Context, peerAddr string, minRev int64, forceSnapshot bool) error {
	if c.transport == nil || peerAddr == "" {
		return nil
	}
	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	_, localRev, _, localCompact := c.store.Meta()
	if !forceSnapshot && minRev > 0 && localRev >= minRev {
		return nil
	}
	req := syncReq{
		FromRev:       localRev,
		ForceSnapshot: forceSnapshot,
	}
	respFrame, err := c.transport.Call(ctx, peerAddr, msgSyncReq, encodeSyncReq(&req))
	if err != nil {
		return err
	}
	if respFrame.Type != msgSyncResp {
		return errors.New("quasar: unexpected sync response frame type")
	}
	resp, err := decodeSyncResp(respFrame.Payload)
	if err != nil {
		return err
	}

	if resp.Term > 0 {
		c.mu.Lock()
		if resp.Term > c.term {
			c.term = resp.Term
			c.store.SetTerm(resp.Term)
		}
		c.mu.Unlock()
	}

	if resp.IsSnapshot && resp.Snapshot != nil {
		return c.store.InstallSnapshot(resp.Snapshot)
	}

	if len(resp.Entries) > 0 {
		if err := c.store.CommitRecords(resp.Entries...); err != nil {
			// If incremental apply fails due to a gap, fall back to full snapshot sync.
			req.ForceSnapshot = true
			snapFrame, serr := c.transport.Call(ctx, peerAddr, msgSyncReq, encodeSyncReq(&req))
			if serr != nil {
				return err
			}
			snapResp, derr := decodeSyncResp(snapFrame.Payload)
			if derr != nil || !snapResp.IsSnapshot || snapResp.Snapshot == nil {
				return err
			}
			return c.store.InstallSnapshot(snapResp.Snapshot)
		}
	}

	// Keep compactRevision aligned with peer after delta catch-up.
	if resp.CompactRevision > localCompact && resp.CompactRevision <= c.store.CurrentRevision() {
		_ = c.store.CommitRecords(walRecord{
			Type:            msgCompact,
			Term:            resp.Term,
			CompactRevision: resp.CompactRevision,
			Revision:        c.store.CurrentRevision(),
		})
	}
	return nil
}

// ensureWriterSynced guarantees that a newly elected Quasar writer has pulled
// every committed entry from the highest-revision peer in its alive quorum and
// fenced its term strictly above all peers before proposing new revisions.
// Caller must hold c.writeMu.
func (c *quasarCluster) ensureWriterSynced(ctx context.Context) (uint64, error) {
	c.mu.RLock()
	if c.writerSyncedTerm != 0 && c.writerSyncedTerm == c.term {
		t := c.term
		c.mu.RUnlock()
		return t, nil
	}
	c.mu.RUnlock()

	// Fresh probe to discover exact highest (revision, term) in the current quorum.
	c.probePeers()

	c.mu.RLock()
	now := time.Now()
	_, localRev, localLastTerm, _ := c.store.Meta()
	var aliveCount int
	var maxTerm uint64 = c.term
	var bestPeer *peerState
	for id, st := range c.alive {
		if id != c.cfg.NodeID && now.Sub(st.lastSeen) > c.cfg.LeaseTimeout {
			continue
		}
		aliveCount++
		if st.term > maxTerm {
			maxTerm = st.term
		}
		if id != c.cfg.NodeID {
			ahead := st.revision > localRev ||
				(st.revision == localRev && st.term > c.term && st.lastEntryTerm != localLastTerm)
			if ahead && (bestPeer == nil || st.revision > bestPeer.revision || (st.revision == bestPeer.revision && st.term > bestPeer.term)) {
				cp := st
				bestPeer = &cp
			}
		}
	}
	c.mu.RUnlock()

	if aliveCount < c.cfg.Quorum {
		return 0, server.ErrNoLeader
	}

	if bestPeer != nil {
		forceSnap := bestPeer.revision == localRev && bestPeer.lastEntryTerm != localLastTerm
		if err := c.catchUpFrom(ctx, bestPeer.addr, bestPeer.revision, forceSnap); err != nil {
			return 0, err
		}
	}

	c.mu.Lock()
	if maxTerm >= c.term {
		c.term = maxTerm + 1
	} else if c.term == 0 {
		c.term = 1
	}
	c.store.SetTerm(c.term)
	c.writerSyncedTerm = c.term
	t := c.term
	c.mu.Unlock()
	return t, nil
}

// ── Quorum Replication ───────────────────────────────────────────────────────

// replicateToQuorum replicates rec to remote peers over native ZAP TCP frames
// and returns nil only once >= (Quorum - 1) remote peers have durably persisted
// it (making Quorum total copies once the writer persists locally).
func (c *quasarCluster) replicateToQuorum(ctx context.Context, term uint64, prevRev int64, prevTerm uint64, rec walRecord) error {
	neededRemote := c.cfg.Quorum - 1
	if neededRemote <= 0 || !c.cfg.isClustered() {
		return nil
	}

	remotes := c.cfg.remotePeers()
	if len(remotes) < neededRemote {
		return server.ErrNoLeader
	}

	type repResult struct {
		ok        bool
		staleTerm uint64
	}
	resCh := make(chan repResult, len(remotes))

	for _, p := range remotes {
		go func(peer PeerInfo) {
			timeout := c.cfg.RPCTimeout
			if c.isPeerFailing(peer.ID) && timeout > 2*time.Second {
				timeout = 2 * time.Second
			}
			rctx, cancel := context.WithTimeout(context.Background(), timeout)
			defer cancel()
			ok, staleTerm := c.replicateOnePeer(rctx, peer, term, prevRev, prevTerm, rec)
			resCh <- repResult{ok: ok, staleTerm: staleTerm}
		}(p)
	}

	acks := 0
	received := 0
	for received < len(remotes) {
		select {
		case <-ctx.Done():
			return ctx.Err()
		case res := <-resCh:
			received++
			if res.staleTerm > 0 {
				c.mu.Lock()
				if res.staleTerm > c.term {
					c.term = res.staleTerm
					c.store.SetTerm(res.staleTerm)
				}
				c.writerSyncedTerm = 0
				c.mu.Unlock()
				return server.ErrNoLeader
			}
			if res.ok {
				acks++
				if acks >= neededRemote {
					return nil
				}
			}
		}
	}

	return server.ErrNoLeader
}

func (c *quasarCluster) replicateOnePeer(ctx context.Context, peer PeerInfo, term uint64, prevRev int64, prevTerm uint64, rec walRecord) (bool, uint64) {
	if sem, ok := c.peerRepSem[peer.ID]; ok {
		if c.isPeerAlive(peer.ID) && !c.isPeerFailing(peer.ID) {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return false, 0
			}
		} else {
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			default:
				return false, 0
			}
		}
	}

	req := appendReq{
		WriterID: c.cfg.NodeID,
		Term:     term,
		PrevRev:  prevRev,
		PrevTerm: prevTerm,
		Records:  []walRecord{rec},
	}

	respFrame, err := c.transport.Call(ctx, peer.Addr, msgAppendReq, encodeAppendReq(&req))
	if err != nil {
		c.markPeerFailed(peer.ID)
		return false, 0
	}
	if respFrame.Type != msgAppendResp {
		c.markPeerFailed(peer.ID)
		return false, 0
	}
	resp, err := decodeAppendResp(respFrame.Payload)
	if err != nil {
		c.markPeerFailed(peer.ID)
		return false, 0
	}
	c.clearPeerFailed(peer.ID)
	if resp.StaleTerm {
		return false, resp.Term
	}
	if resp.OK {
		return true, 0
	}
	if !resp.NeedSync {
		return false, 0
	}

	// Peer is lagging behind prevRev: send either incremental catch-up batch + rec
	// or a full snapshot followed by rec.
	syncPayload := c.store.SyncPayload(resp.Revision, false)
	if syncPayload.IsSnapshot && syncPayload.Snapshot != nil {
		snapRespFrame, serr := c.transport.Call(ctx, peer.Addr, msgSnapshot, encodeSnapshotPayload(syncPayload.Snapshot))
		if serr != nil || snapRespFrame.Type != msgAppendResp {
			return false, 0
		}
		sr, derr := decodeAppendResp(snapRespFrame.Payload)
		if derr != nil || !sr.OK {
			return false, sr.Term
		}
		// Now send the new record on top of the installed snapshot.
		retryFrame, rerr := c.transport.Call(ctx, peer.Addr, msgAppendReq, encodeAppendReq(&req))
		if rerr != nil || retryFrame.Type != msgAppendResp {
			return false, 0
		}
		rr, derr := decodeAppendResp(retryFrame.Payload)
		if derr != nil {
			return false, 0
		}
		if rr.StaleTerm {
			return false, rr.Term
		}
		return rr.OK, 0
	}

	// Incremental catch-up + new record in a single ZAP append frame.
	batch := make([]walRecord, 0, len(syncPayload.Entries)+1)
	batch = append(batch, syncPayload.Entries...)
	batch = append(batch, rec)
	retryReq := appendReq{
		WriterID: c.cfg.NodeID,
		Term:     term,
		PrevRev:  resp.Revision,
		PrevTerm: 0, // skip prevTerm check on catch-up batch
		Records:  batch,
	}
	retryFrame, rerr := c.transport.Call(ctx, peer.Addr, msgAppendReq, encodeAppendReq(&retryReq))
	if rerr != nil || retryFrame.Type != msgAppendResp {
		return false, 0
	}
	rr, derr := decodeAppendResp(retryFrame.Payload)
	if derr != nil {
		return false, 0
	}
	if rr.StaleTerm {
		return false, rr.Term
	}
	return rr.OK, 0
}

// ── Linearizable Read Fence (ReadIndex) ──────────────────────────────────────

// ensureLinearizableRead verifies quorum lease on the writer, or performs a
// lightweight ZAP ReadIndex check + catch-up on followers so reads across all
// cluster nodes are strictly linearizable.
func (c *quasarCluster) ensureLinearizableRead(ctx context.Context) error {
	if !c.cfg.isClustered() {
		return nil
	}

	attempts := 4
	for attempt := 0; attempt < attempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return err
		}
		hasQuorum, writerID, writerAddr, _, _ := c.clusterRole()
		if !hasQuorum {
			c.probePeers()
			hasQuorum, writerID, writerAddr, _, _ = c.clusterRole()
			if !hasQuorum {
				return server.ErrNoLeader
			}
		}

		if writerID == c.cfg.NodeID {
			return nil
		}

		rctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
		respFrame, err := c.transport.Call(rctx, writerAddr, msgReadIndexReq, nil)
		cancel()
		if err != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(c.cfg.HeartbeatInterval / 2):
				c.probePeers()
				continue
			}
		}
		if respFrame.Type != msgReadIndexResp {
			return server.ErrNoLeader
		}
		resp, err := decodeReadIndexResp(respFrame.Payload)
		if err != nil {
			return err
		}
		if !resp.OK {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(c.cfg.HeartbeatInterval / 2):
				c.probePeers()
				continue
			}
		}

		if resp.Revision > c.store.CurrentRevision() {
			if err := c.catchUpFrom(ctx, writerAddr, resp.Revision, false); err != nil {
				return err
			}
		}
		return nil
	}
	return server.ErrNoLeader
}

// ensureRevision catches up a follower to at least minRev if a caller explicitly
// requests a revision ahead of the local WAL (preventing K8s "Too large resource
// version" errors during 1ms replication races).
func (c *quasarCluster) ensureRevision(ctx context.Context, minRev int64) error {
	if !c.cfg.isClustered() || minRev <= 0 || c.store.CurrentRevision() >= minRev {
		return nil
	}
	hasQuorum, writerID, writerAddr, _, _ := c.clusterRole()
	if !hasQuorum || writerID == c.cfg.NodeID || writerAddr == "" {
		return nil
	}
	return c.catchUpFrom(ctx, writerAddr, minRev, false)
}

// ── Follower-to-Writer Forwarding ────────────────────────────────────────────

func (c *quasarCluster) forwardWrite(ctx context.Context, writerAddr string, req forwardWriteReq) (forwardWriteResp, error) {
	rctx, cancel := context.WithTimeout(ctx, c.cfg.RPCTimeout)
	defer cancel()

	respFrame, err := c.transport.Call(rctx, writerAddr, msgForwardWriteReq, encodeForwardWriteReq(&req))
	if err != nil {
		return forwardWriteResp{}, err
	}
	if respFrame.Type != msgForwardWriteRsp {
		return forwardWriteResp{}, errors.New("quasar: unexpected forward-write response frame")
	}
	resp, err := decodeForwardWriteResp(respFrame.Payload)
	if err != nil {
		return forwardWriteResp{}, err
	}
	// Ensure read-your-writes locally if the replication frame hasn't landed yet.
	if resp.ErrCode == errCodeNone && resp.Rev > c.store.CurrentRevision() {
		_ = c.catchUpFrom(ctx, writerAddr, resp.Rev, false)
	}
	return resp, nil
}

// ── Inbound ZAP Peer RPC Dispatcher ──────────────────────────────────────────

func (c *quasarCluster) handleFrame(req zapFrame) zapFrame {
	switch req.Type {
	case msgHeartbeatReq:
		return c.handleHeartbeat(req.Payload)
	case msgAppendReq:
		return c.handleAppend(req.Payload)
	case msgSnapshot:
		return c.handleInstallSnapshot(req.Payload)
	case msgSyncReq:
		return c.handleSync(req.Payload)
	case msgForwardWriteReq:
		return c.handleForwardWrite(req.Payload)
	case msgReadIndexReq:
		return c.handleReadIndex()
	default:
		return zapFrame{
			Type:    msgAppendResp,
			Payload: encodeAppendResp(&appendResp{ErrMsg: "unknown ZAP message type"}),
		}
	}
}

func (c *quasarCluster) handleHeartbeat(payload []byte) zapFrame {
	in, err := decodeHeartbeat(payload)
	if err == nil {
		c.ingestHeartbeat(in)
	}
	c.mu.RLock()
	localTerm := c.term
	writer := c.currentWriter
	aliveCnt := uint32(len(c.alive))
	c.mu.RUnlock()
	_, rev, lastTerm, compactRev := c.store.Meta()
	out := heartbeatMsg{
		NodeID:          c.cfg.NodeID,
		Addr:            c.cfg.AdvertiseAddr,
		Term:            localTerm,
		Revision:        rev,
		LastEntryTerm:   lastTerm,
		CompactRevision: compactRev,
		WriterID:        writer,
		AliveCount:      aliveCnt,
	}
	return zapFrame{Type: msgHeartbeatResp, Payload: encodeHeartbeat(&out)}
}

func (c *quasarCluster) handleAppend(payload []byte) zapFrame {
	req, err := decodeAppendReq(payload)
	if err != nil {
		return zapFrame{Type: msgAppendResp, Payload: encodeAppendResp(&appendResp{ErrMsg: err.Error()})}
	}

	c.mu.Lock()
	if req.WriterID != "" && req.WriterID != c.cfg.NodeID {
		st := c.alive[req.WriterID]
		st.id = req.WriterID
		if st.addr == "" {
			st.addr, _ = c.cfg.peerAddr(req.WriterID)
		}
		st.lastSeen = time.Now()
		if req.Term > st.term {
			st.term = req.Term
		}
		c.alive[req.WriterID] = st
	}
	localTerm := c.term
	if req.Term < localTerm {
		c.mu.Unlock()
		return zapFrame{
			Type: msgAppendResp,
			Payload: encodeAppendResp(&appendResp{
				StaleTerm: true,
				Term:      localTerm,
				Revision:  c.store.CurrentRevision(),
			}),
		}
	}
	if req.Term > c.term {
		c.term = req.Term
		c.store.SetTerm(req.Term)
		localTerm = req.Term
	}
	c.mu.Unlock()

	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	_, localRev, localLastTerm, _ := c.store.Meta()
	if req.PrevRev > localRev {
		return zapFrame{
			Type: msgAppendResp,
			Payload: encodeAppendResp(&appendResp{
				NeedSync: true,
				Term:     localTerm,
				Revision: localRev,
			}),
		}
	}
	if req.PrevRev == localRev && localRev > 0 && req.PrevTerm != 0 && req.PrevTerm != localLastTerm {
		// Uncommitted tail divergence: request snapshot catch-up.
		return zapFrame{
			Type: msgAppendResp,
			Payload: encodeAppendResp(&appendResp{
				NeedSync: true,
				Term:     localTerm,
				Revision: 0,
			}),
		}
	}

	if err := c.store.CommitRecords(req.Records...); err != nil {
		return zapFrame{
			Type: msgAppendResp,
			Payload: encodeAppendResp(&appendResp{
				NeedSync: true,
				Term:     localTerm,
				Revision: c.store.CurrentRevision(),
				ErrMsg:   err.Error(),
			}),
		}
	}

	return zapFrame{
		Type: msgAppendResp,
		Payload: encodeAppendResp(&appendResp{
			OK:       true,
			Term:     localTerm,
			Revision: c.store.CurrentRevision(),
		}),
	}
}

func (c *quasarCluster) handleInstallSnapshot(payload []byte) zapFrame {
	snap, err := decodeSnapshotPayload(payload)
	if err != nil {
		return zapFrame{Type: msgAppendResp, Payload: encodeAppendResp(&appendResp{ErrMsg: err.Error()})}
	}

	c.mu.Lock()
	if snap.Term < c.term {
		t := c.term
		c.mu.Unlock()
		return zapFrame{
			Type: msgAppendResp,
			Payload: encodeAppendResp(&appendResp{
				StaleTerm: true,
				Term:      t,
				Revision:  c.store.CurrentRevision(),
			}),
		}
	}
	if snap.Term > c.term {
		c.term = snap.Term
	}
	localTerm := c.term
	c.mu.Unlock()

	c.syncMu.Lock()
	defer c.syncMu.Unlock()

	if err := c.store.InstallSnapshot(snap); err != nil {
		return zapFrame{Type: msgAppendResp, Payload: encodeAppendResp(&appendResp{ErrMsg: err.Error()})}
	}
	return zapFrame{
		Type: msgAppendResp,
		Payload: encodeAppendResp(&appendResp{
			OK:       true,
			Term:     localTerm,
			Revision: c.store.CurrentRevision(),
		}),
	}
}

func (c *quasarCluster) handleSync(payload []byte) zapFrame {
	req, err := decodeSyncReq(payload)
	if err != nil {
		return zapFrame{Type: msgSyncResp, Payload: encodeSyncResp(&syncResp{})}
	}
	resp := c.store.SyncPayload(req.FromRev, req.ForceSnapshot)
	c.mu.RLock()
	if c.term > resp.Term {
		resp.Term = c.term
	}
	c.mu.RUnlock()
	return zapFrame{Type: msgSyncResp, Payload: encodeSyncResp(&resp)}
}

func (c *quasarCluster) handleReadIndex() zapFrame {
	hasQuorum, writerID, _, term, _ := c.clusterRole()
	if !hasQuorum || writerID != c.cfg.NodeID {
		return zapFrame{
			Type: msgReadIndexResp,
			Payload: encodeReadIndexResp(&readIndexResp{
				OK:       false,
				Term:     term,
				WriterID: writerID,
			}),
		}
	}
	return zapFrame{
		Type: msgReadIndexResp,
		Payload: encodeReadIndexResp(&readIndexResp{
			OK:       true,
			Term:     term,
			Revision: c.store.CurrentRevision(),
			WriterID: writerID,
		}),
	}
}

func (c *quasarCluster) handleForwardWrite(payload []byte) zapFrame {
	req, err := decodeForwardWriteReq(payload)
	if err != nil {
		code, msg := errorToCode(err)
		return zapFrame{
			Type:    msgForwardWriteRsp,
			Payload: encodeForwardWriteResp(&forwardWriteResp{ErrCode: code, ErrMsg: msg}),
		}
	}

	ctx, cancel := context.WithTimeout(context.Background(), c.cfg.RPCTimeout)
	defer cancel()

	var resp forwardWriteResp
	var opErr error
	switch req.Op {
	case writeOpCreate:
		resp.Rev, opErr = c.backend.create(ctx, req.Key, req.Value, req.Lease, false)
		resp.OK = opErr == nil
	case writeOpUpdate:
		resp.Rev, resp.KV, resp.OK, opErr = c.backend.update(ctx, req.Key, req.Value, req.Revision, req.Lease, false)
	case writeOpDelete:
		resp.Rev, resp.KV, resp.OK, opErr = c.backend.delete(ctx, req.Key, req.Revision, false)
	case writeOpCompact:
		resp.Rev, opErr = c.backend.compact(ctx, req.Revision, false)
		resp.OK = opErr == nil
	default:
		opErr = errors.New("quasar: unknown forwarded write op")
	}

	resp.ErrCode, resp.ErrMsg = errorToCode(opErr)
	return zapFrame{
		Type:    msgForwardWriteRsp,
		Payload: encodeForwardWriteResp(&resp),
	}
}
