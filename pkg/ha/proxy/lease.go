package proxy

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"net"
	"strings"
	"sync"
	"time"

	clientv3 "go.etcd.io/etcd/client/v3"
)

const (
	defaultWriterLeaseKey = "/hanzo/ha/pg/writer"
	defaultLeaseTTL       = 15 * time.Second
	defaultRenewInterval  = 4 * time.Second
	defaultUnhealthyLimit = 3
	defaultTakeoverJitter = 2 * time.Second
	defaultKineRPCMaxWait = 2500 * time.Millisecond
)

// WriterLease is persisted at /hanzo/ha/pg/writer in the 3-node hanzo-kine
// Quasar+ZAP datastore (2/3 CFT quorum across evo, dgx, van; note this is
// 2/3 CFT quorum, NOT HIP-0125's 7-voter 5/7 BFT finality).
type WriterLease struct {
	Node      string    `json:"node"`
	IP        string    `json:"ip"`
	Epoch     uint64    `json:"epoch"`
	TTLSec    int       `json:"ttl_seconds,omitempty"`
	ExpiresAt time.Time `json:"expires_at"`
	UpdatedAt time.Time `json:"updated_at"`
}

// LeaseRecord pairs the parsed WriterLease with its kine/etcd ModRevision for
// atomic Compare-And-Swap updates.
type LeaseRecord struct {
	Lease  WriterLease
	ModRev int64
	Exists bool
}

// LeaseStore abstracts the kine/etcd v3 CAS operations so WriterElector can be
// thoroughly unit-tested with deterministic in-memory fault injection.
type LeaseStore interface {
	Get(ctx context.Context, key string) (LeaseRecord, error)
	Create(ctx context.Context, key string, lease WriterLease) (bool, LeaseRecord, error)
	CompareAndSwap(ctx context.Context, key string, expectedModRev int64, next WriterLease) (bool, LeaseRecord, error)
}

// KineLeaseStore talks to the 3-node hanzo-kine Quasar+ZAP cluster over etcd v3
// gRPC. Because kine implements Kubernetes-compatible Txn CAS on ModRevision
// (and intentionally does not implement LeaseKeepAlive), lease liveness is
// enforced via TTL-checked JSON timestamps committed with atomic ModRevision CAS.
type KineLeaseStore struct {
	endpoints []string
	mu        sync.Mutex
	client    *clientv3.Client
	closed    bool
}

func NewKineLeaseStore(endpoints []string) *KineLeaseStore {
	clean := make([]string, 0, len(endpoints))
	for _, ep := range endpoints {
		ep = strings.TrimSpace(ep)
		if ep != "" {
			clean = append(clean, ep)
		}
	}
	return &KineLeaseStore{endpoints: clean}
}

func (s *KineLeaseStore) getClient() (*clientv3.Client, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return nil, errors.New("kine: lease store closed")
	}
	if s.client != nil {
		return s.client, nil
	}
	if len(s.endpoints) == 0 {
		return nil, errors.New("kine: no endpoints configured")
	}
	cli, err := clientv3.New(clientv3.Config{
		Endpoints:   s.endpoints,
		DialTimeout: 2 * time.Second,
	})
	if err != nil {
		return nil, err
	}
	s.client = cli
	return cli, nil
}

func (s *KineLeaseStore) resetClient() {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.client != nil {
		_ = s.client.Close()
		s.client = nil
	}
}

func (s *KineLeaseStore) Close() {
	s.mu.Lock()
	s.closed = true
	cli := s.client
	s.client = nil
	s.mu.Unlock()
	if cli != nil {
		_ = cli.Close()
	}
}

func (s *KineLeaseStore) Get(ctx context.Context, key string) (LeaseRecord, error) {
	cli, err := s.getClient()
	if err != nil {
		return LeaseRecord{}, err
	}
	rctx, cancel := context.WithTimeout(ctx, defaultKineRPCMaxWait)
	defer cancel()
	resp, err := cli.Get(rctx, key)
	if err != nil {
		s.resetClient()
		return LeaseRecord{}, err
	}
	if len(resp.Kvs) == 0 {
		return LeaseRecord{Exists: false}, nil
	}
	var lease WriterLease
	if err := json.Unmarshal(resp.Kvs[0].Value, &lease); err != nil {
		return LeaseRecord{}, fmt.Errorf("kine: unmarshal lease %q: %w", key, err)
	}
	return LeaseRecord{
		Lease:  lease,
		ModRev: resp.Kvs[0].ModRevision,
		Exists: true,
	}, nil
}

// Create executes a kine-compatible create transaction:
//
//	If(ModRevision(key) == 0).Then(Put(key, json))
func (s *KineLeaseStore) Create(ctx context.Context, key string, lease WriterLease) (bool, LeaseRecord, error) {
	cli, err := s.getClient()
	if err != nil {
		return false, LeaseRecord{}, err
	}
	payload, err := json.Marshal(lease)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	rctx, cancel := context.WithTimeout(ctx, defaultKineRPCMaxWait)
	defer cancel()
	resp, err := cli.Txn(rctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", 0)).
		Then(clientv3.OpPut(key, string(payload))).
		Commit()
	if err != nil {
		s.resetClient()
		return false, LeaseRecord{}, err
	}
	if resp.Succeeded {
		modRev := int64(0)
		if resp.Header != nil {
			modRev = resp.Header.Revision
		}
		return true, LeaseRecord{Lease: lease, ModRev: modRev, Exists: true}, nil
	}
	// Another node created the key concurrently; read authoritative value.
	cur, err := s.Get(ctx, key)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	return false, cur, nil
}

// CompareAndSwap executes a kine-compatible CAS update transaction:
//
//	If(ModRevision(key) == expectedModRev).Then(Put(key, json)).Else(Get(key))
func (s *KineLeaseStore) CompareAndSwap(ctx context.Context, key string, expectedModRev int64, next WriterLease) (bool, LeaseRecord, error) {
	cli, err := s.getClient()
	if err != nil {
		return false, LeaseRecord{}, err
	}
	payload, err := json.Marshal(next)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	rctx, cancel := context.WithTimeout(ctx, defaultKineRPCMaxWait)
	defer cancel()
	resp, err := cli.Txn(rctx).
		If(clientv3.Compare(clientv3.ModRevision(key), "=", expectedModRev)).
		Then(clientv3.OpPut(key, string(payload))).
		Else(clientv3.OpGet(key)).
		Commit()
	if err != nil {
		s.resetClient()
		return false, LeaseRecord{}, err
	}
	if resp.Succeeded {
		modRev := expectedModRev + 1
		if resp.Header != nil && resp.Header.Revision > 0 {
			modRev = resp.Header.Revision
		}
		return true, LeaseRecord{Lease: next, ModRev: modRev, Exists: true}, nil
	}
	// Parse current authoritative value from Else(OpGet) response.
	if len(resp.Responses) > 0 && resp.Responses[0].GetResponseRange() != nil && len(resp.Responses[0].GetResponseRange().Kvs) > 0 {
		kv := resp.Responses[0].GetResponseRange().Kvs[0]
		var cur WriterLease
		if err := json.Unmarshal(kv.Value, &cur); err == nil {
			return false, LeaseRecord{Lease: cur, ModRev: kv.ModRevision, Exists: true}, nil
		}
	}
	cur, err := s.Get(ctx, key)
	if err != nil {
		return false, LeaseRecord{}, err
	}
	return false, cur, nil
}

// NodePeer maps a cluster node name (evo, dgx, van) to its LAN IP.
type NodePeer struct {
	Name string
	IP   string
}

// ElectorConfig configures WriterElector.
type ElectorConfig struct {
	Store          LeaseStore
	Key            string
	SelfNode       string
	SelfIP         string
	PreferredNode  string // preferred initial bootstrap writer (e.g. "evo")
	Peers          []NodePeer
	LeaseTTL       time.Duration
	RenewInterval  time.Duration
	UnhealthyLimit int
	TakeoverJitter time.Duration
	ProbePG        func(addr string) bool
	Now            func() time.Time
}

// ElectorDecision is the resolved PG18 writer target for a single reconciliation tick.
type ElectorDecision struct {
	Node         string
	IP           string
	Epoch        uint64
	Source       string // "kine-lease", "kine-bootstrap", "kine-takeover", "fallback-held", "fallback-probe"
	ExpiresAt    time.Time
	KineDegraded bool
}

// WriterElector maintains an authoritative, non-flapping PG18 writer lease in
// hanzo-kine (2/3 CFT quorum) with monotonic epoch fencing and graceful outage
// fallback.
type WriterElector struct {
	store          LeaseStore
	key            string
	selfNode       string
	selfIP         string
	preferredNode  string
	peers          []NodePeer
	leaseTTL       time.Duration
	renewInterval  time.Duration
	unhealthyLimit int
	takeoverJitter time.Duration
	probePG        func(addr string) bool
	now            func() time.Time

	mu                 sync.Mutex
	lastSeenEpoch      uint64
	lastWriterNode     string
	lastWriterIP       string
	localUnhealthyHits int
}

func NewWriterElector(cfg ElectorConfig) *WriterElector {
	key := cfg.Key
	if key == "" {
		key = defaultWriterLeaseKey
	}
	ttl := cfg.LeaseTTL
	if ttl <= 0 {
		ttl = defaultLeaseTTL
	}
	renew := cfg.RenewInterval
	if renew <= 0 {
		renew = defaultRenewInterval
	}
	unhealthyLimit := cfg.UnhealthyLimit
	if unhealthyLimit <= 0 {
		unhealthyLimit = defaultUnhealthyLimit
	}
	jitter := cfg.TakeoverJitter
	if jitter < 0 {
		jitter = 0
	}
	probe := cfg.ProbePG
	if probe == nil {
		probe = checkPG
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}
	return &WriterElector{
		store:          cfg.Store,
		key:            key,
		selfNode:       cfg.SelfNode,
		selfIP:         cfg.SelfIP,
		preferredNode:  cfg.PreferredNode,
		peers:          append([]NodePeer(nil), cfg.Peers...),
		leaseTTL:       ttl,
		renewInterval:  renew,
		unhealthyLimit: unhealthyLimit,
		takeoverJitter: jitter,
		probePG:        probe,
		now:            nowFn,
	}
}

func (e *WriterElector) peerByName(name string) (NodePeer, bool) {
	for _, p := range e.peers {
		if p.Name == name {
			return p, true
		}
	}
	return NodePeer{}, false
}

func (e *WriterElector) peerIndex(name string) int {
	for i, p := range e.peers {
		if p.Name == name {
			return i
		}
	}
	return len(e.peers)
}

func (e *WriterElector) selfHealthy() bool {
	if e.selfIP == "" {
		return false
	}
	if e.probePG(net.JoinHostPort(e.selfIP, "5432")) {
		e.localUnhealthyHits = 0
		return true
	}
	e.localUnhealthyHits++
	return false
}

func (e *WriterElector) fallbackLocked() ElectorDecision {
	// Graceful fallback: hold last known healthy writer first so transient kine
	// blips never disrupt live SQL connections.
	if e.lastWriterIP != "" && e.probePG(net.JoinHostPort(e.lastWriterIP, "5432")) {
		return ElectorDecision{
			Node:         e.lastWriterNode,
			IP:           e.lastWriterIP,
			Epoch:        e.lastSeenEpoch,
			Source:       "fallback-held",
			KineDegraded: true,
		}
	}
	// If last writer is also unreachable, fall back to ordered PG18 protocol probe.
	for _, p := range e.peers {
		if p.IP != "" && e.probePG(net.JoinHostPort(p.IP, "5432")) {
			e.lastWriterNode = p.Name
			e.lastWriterIP = p.IP
			return ElectorDecision{
				Node:         p.Name,
				IP:           p.IP,
				Epoch:        e.lastSeenEpoch,
				Source:       "fallback-probe",
				KineDegraded: true,
			}
		}
	}
	return ElectorDecision{
		Node:         e.lastWriterNode,
		IP:           e.lastWriterIP,
		Epoch:        e.lastSeenEpoch,
		Source:       "fallback-none",
		KineDegraded: true,
	}
}

func (e *WriterElector) rememberLocked(l WriterLease) {
	if l.Epoch >= e.lastSeenEpoch {
		e.lastSeenEpoch = l.Epoch
		e.lastWriterNode = l.Node
		e.lastWriterIP = l.IP
	}
}

// Reconcile performs one deterministic consensus step against hanzo-kine and
// returns the authoritative PG18 writer target.
func (e *WriterElector) Reconcile(ctx context.Context) ElectorDecision {
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.store == nil {
		return e.fallbackLocked()
	}

	now := e.now().UTC()
	rec, err := e.store.Get(ctx, e.key)
	if err != nil {
		log.Printf("[pg-elector] kine get failed (falling back safely): %v", err)
		return e.fallbackLocked()
	}

	// Case 1: Bootstrap (no lease exists yet).
	if !rec.Exists {
		return e.bootstrapLocked(ctx, now)
	}

	lease := rec.Lease

	// Stale-writer / epoch regression fencing: never accept an epoch older than
	// what this proxy has already observed.
	if lease.Epoch < e.lastSeenEpoch {
		log.Printf("[pg-elector] fencing stale kine epoch=%d < lastSeen=%d (holder=%s)", lease.Epoch, e.lastSeenEpoch, lease.Node)
		return ElectorDecision{
			Node:   e.lastWriterNode,
			IP:     e.lastWriterIP,
			Epoch:  e.lastSeenEpoch,
			Source: "fenced-stale-read",
		}
	}

	expired := !now.Before(lease.ExpiresAt)

	// Case 2: Active (unexpired) lease — strictly pinned to lease holder.
	if !expired {
		e.rememberLocked(lease)
		if lease.Node == e.selfNode && e.selfNode != "" {
			healthy := e.selfHealthy()
			if healthy && (now.Sub(lease.UpdatedAt) >= e.renewInterval || lease.ExpiresAt.Sub(now) <= e.leaseTTL/2) {
				renewed := WriterLease{
					Node:      e.selfNode,
					IP:        e.selfIP,
					Epoch:     lease.Epoch,
					TTLSec:    int(e.leaseTTL.Seconds()),
					UpdatedAt: now,
					ExpiresAt: now.Add(e.leaseTTL),
				}
				ok, latest, casErr := e.store.CompareAndSwap(ctx, e.key, rec.ModRev, renewed)
				if casErr != nil {
					log.Printf("[pg-elector] lease renew error (holding current lease): %v", casErr)
				} else if ok {
					e.rememberLocked(renewed)
					return ElectorDecision{
						Node:      renewed.Node,
						IP:        renewed.IP,
						Epoch:     renewed.Epoch,
						Source:    "kine-lease",
						ExpiresAt: renewed.ExpiresAt,
					}
				} else if latest.Exists && latest.Lease.Epoch >= e.lastSeenEpoch {
					e.rememberLocked(latest.Lease)
					return ElectorDecision{
						Node:      latest.Lease.Node,
						IP:        latest.Lease.IP,
						Epoch:     latest.Lease.Epoch,
						Source:    "kine-lease",
						ExpiresAt: latest.Lease.ExpiresAt,
					}
				}
			} else if !healthy {
				log.Printf("[pg-elector] local PG18 unhealthy (%d/%d); withholding lease renewal so failover can proceed cleanly", e.localUnhealthyHits, e.unhealthyLimit)
			}
		}
		// Never preempt an active lease even if self (e.g., rebooted evo) is healthy!
		return ElectorDecision{
			Node:      lease.Node,
			IP:        lease.IP,
			Epoch:     lease.Epoch,
			Source:    "kine-lease",
			ExpiresAt: lease.ExpiresAt,
		}
	}

	// Case 3: Lease expired — eligible healthy node acquires next monotonic epoch via CAS.
	healthy := e.selfHealthy()
	if !healthy || e.selfNode == "" || e.selfIP == "" {
		// We cannot take over; if current holder is still reachable via PG probe keep it, else fallback.
		e.rememberLocked(lease)
		if lease.IP != "" && e.probePG(net.JoinHostPort(lease.IP, "5432")) {
			return ElectorDecision{
				Node:      lease.Node,
				IP:        lease.IP,
				Epoch:     lease.Epoch,
				Source:    "kine-expired-awaiting-peer",
				ExpiresAt: lease.ExpiresAt,
			}
		}
		return e.fallbackLocked()
	}

	// Optional deterministic grace window so higher-priority healthy standby claims
	// cleanly without unnecessary CAS contention; still safe under simultaneous race.
	if lease.Node != e.selfNode && e.takeoverJitter > 0 && now.Sub(lease.ExpiresAt) < e.takeoverJitter {
		myIdx := e.peerIndex(e.selfNode)
		for i, p := range e.peers {
			if i >= myIdx {
				break
			}
			if p.Name == lease.Node {
				continue
			}
			if p.IP != "" && e.probePG(net.JoinHostPort(p.IP, "5432")) {
				// Yield briefly to higher-priority healthy candidate.
				return ElectorDecision{
					Node:      lease.Node,
					IP:        lease.IP,
					Epoch:     lease.Epoch,
					Source:    "kine-expired-yield",
					ExpiresAt: lease.ExpiresAt,
				}
			}
		}
	}

	nextEpoch := lease.Epoch + 1
	if nextEpoch <= e.lastSeenEpoch {
		nextEpoch = e.lastSeenEpoch + 1
	}
	candidate := WriterLease{
		Node:      e.selfNode,
		IP:        e.selfIP,
		Epoch:     nextEpoch,
		TTLSec:    int(e.leaseTTL.Seconds()),
		UpdatedAt: now,
		ExpiresAt: now.Add(e.leaseTTL),
	}
	ok, latest, casErr := e.store.CompareAndSwap(ctx, e.key, rec.ModRev, candidate)
	if casErr != nil {
		log.Printf("[pg-elector] kine CAS takeover failed (falling back): %v", casErr)
		return e.fallbackLocked()
	}
	if ok {
		log.Printf("[pg-elector] acquired PG18 writer lease via kine 2/3 CFT CAS: %s (%s) epoch=%d -> %s (%s) epoch=%d",
			lease.Node, lease.IP, lease.Epoch, candidate.Node, candidate.IP, candidate.Epoch)
		e.rememberLocked(candidate)
		return ElectorDecision{
			Node:      candidate.Node,
			IP:        candidate.IP,
			Epoch:     candidate.Epoch,
			Source:    "kine-takeover",
			ExpiresAt: candidate.ExpiresAt,
		}
	}
	// Lost CAS race; adopt the authoritative winner immediately.
	if latest.Exists && latest.Lease.Epoch >= e.lastSeenEpoch {
		e.rememberLocked(latest.Lease)
		return ElectorDecision{
			Node:      latest.Lease.Node,
			IP:        latest.Lease.IP,
			Epoch:     latest.Lease.Epoch,
			Source:    "kine-lease",
			ExpiresAt: latest.Lease.ExpiresAt,
		}
	}
	return e.fallbackLocked()
}

func (e *WriterElector) bootstrapLocked(ctx context.Context, now time.Time) ElectorDecision {
	var initNode, initIP string

	// Prefer the configured bootstrap writer (evo) whenever its PG18 is healthy.
	if e.preferredNode != "" {
		if pref, ok := e.peerByName(e.preferredNode); ok && pref.IP != "" && e.probePG(net.JoinHostPort(pref.IP, "5432")) {
			initNode = pref.Name
			initIP = pref.IP
		}
	}
	// Otherwise elect self if healthy.
	if initIP == "" && e.selfHealthy() {
		initNode = e.selfNode
		initIP = e.selfIP
	}
	// Otherwise pick first healthy peer in order.
	if initIP == "" {
		for _, p := range e.peers {
			if p.IP != "" && e.probePG(net.JoinHostPort(p.IP, "5432")) {
				initNode = p.Name
				initIP = p.IP
				break
			}
		}
	}
	if initIP == "" {
		return e.fallbackLocked()
	}

	nextEpoch := uint64(1)
	if e.lastSeenEpoch >= nextEpoch {
		nextEpoch = e.lastSeenEpoch + 1
	}
	boot := WriterLease{
		Node:      initNode,
		IP:        initIP,
		Epoch:     nextEpoch,
		TTLSec:    int(e.leaseTTL.Seconds()),
		UpdatedAt: now,
		ExpiresAt: now.Add(e.leaseTTL),
	}
	ok, latest, err := e.store.Create(ctx, e.key, boot)
	if err != nil {
		log.Printf("[pg-elector] kine bootstrap create failed (falling back): %v", err)
		return e.fallbackLocked()
	}
	if ok {
		log.Printf("[pg-elector] bootstrapped PG18 writer lease in kine 2/3 CFT quorum: node=%s ip=%s epoch=%d ttl=%ds",
			boot.Node, boot.IP, boot.Epoch, boot.TTLSec)
		e.rememberLocked(boot)
		return ElectorDecision{
			Node:      boot.Node,
			IP:        boot.IP,
			Epoch:     boot.Epoch,
			Source:    "kine-bootstrap",
			ExpiresAt: boot.ExpiresAt,
		}
	}
	if latest.Exists {
		e.rememberLocked(latest.Lease)
		return ElectorDecision{
			Node:      latest.Lease.Node,
			IP:        latest.Lease.IP,
			Epoch:     latest.Lease.Epoch,
			Source:    "kine-lease",
			ExpiresAt: latest.Lease.ExpiresAt,
		}
	}
	return e.fallbackLocked()
}
