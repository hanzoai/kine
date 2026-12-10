// Package proxy implements the local-loopback HA failover proxy for the 3-node
// Sovereign Production cluster (evo=10.0.0.57, dgx=10.0.0.19, van=10.0.0.235).
//
// Consensus architecture:
//   - Authoritative PG18 writer pinning uses hanzo-kine backed by native Quasar+ZAP
//     with quorum=2 across 3 nodes (evo, dgx, van). This is a 2/3 CFT quorum
//     (NOT HIP-0125's 7-voter 5/7 BFT finality).
//   - Hanzo KV (hanzoai/kv) failover uses the 3-node Hanzo KV Sentinel quorum
//     (quorum=2) with live RESP PING -> +PONG verification.
package proxy

import (
	"context"
	"encoding/json"
	"fmt"
	"log"
	"net"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Config configures the embedded HA failover proxy. All fields match the
// hanzo-ha-proxy CLI flags and can be overlaid via JSON.
type Config struct {
	NodeID          string `json:"node_id"`
	Peers           string `json:"peers"`
	PreferredWriter string `json:"preferred_writer"`
	KineEndpoints   string `json:"kine_endpoints"`
	PGLeaseKey      string `json:"pg_lease_key"`
	PGLeaseTTLSecs  int    `json:"pg_lease_ttl_secs"`

	PGListen     string `json:"pg_listen"`
	PGZapListen  string `json:"pg_zap_listen"`
	PGReadListen string `json:"pg_read_listen"`

	Sentinels    string `json:"sentinels"`
	SentinelName string `json:"sentinel_name"`
	KVListen     string `json:"kv_listen"`

	S3Hosts  string `json:"s3_hosts"`
	S3Listen string `json:"s3_listen"`

	EnsoListen string `json:"enso_listen"`
	ZenListen  string `json:"zen_listen"`
	KaiListen  string `json:"kai_listen"`
	EnsoHosts  string `json:"enso_hosts"`
	ZenHosts   string `json:"zen_hosts"`
	KaiHosts   string `json:"kai_hosts"`

	IntervalSecs int `json:"interval_secs"`
}

// DefaultConfig returns the Sovereign Production 3-node cluster defaults.
func DefaultConfig() Config {
	return Config{
		NodeID:          "",
		Peers:           "evo=10.0.0.57,dgx=10.0.0.19,van=10.0.0.235",
		PreferredWriter: "evo",
		KineEndpoints:   "10.0.0.19:2379,10.0.0.57:2379,10.0.0.235:2379",
		PGLeaseKey:      defaultWriterLeaseKey,
		PGLeaseTTLSecs:  int(defaultLeaseTTL.Seconds()),

		PGListen:     "127.0.0.1:5435",
		PGZapListen:  "127.0.0.1:9655",
		PGReadListen: "127.0.0.1:5436",

		Sentinels:    "10.0.0.57:26379,10.0.0.19:26379,10.0.0.235:26379",
		SentinelName: "hanzo-kv",
		KVListen:     "127.0.0.1:6381",

		S3Hosts:  "10.0.0.57:9000,10.0.0.19:9000,10.0.0.235:9000",
		S3Listen: "127.0.0.1:9005",

		EnsoListen: "127.0.0.1:8085",
		ZenListen:  "127.0.0.1:8086",
		KaiListen:  "127.0.0.1:8087",
		EnsoHosts:  "",
		ZenHosts:   "",
		KaiHosts:   "",

		IntervalSecs: 2,
	}
}

func decodeCSVOrArray(raw json.RawMessage, dst *string) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") {
		var list []string
		if err := json.Unmarshal(raw, &list); err != nil {
			return err
		}
		*dst = strings.Join(list, ",")
		return nil
	}
	return json.Unmarshal(raw, dst)
}

// UnmarshalJSON overlays JSON onto an existing Config (preserving defaults for
// omitted fields) and accepts either a comma-separated string or a JSON string
// array for list-valued fields (peers, kine_endpoints, sentinels, *_hosts).
func (c *Config) UnmarshalJSON(data []byte) error {
	var raw map[string]json.RawMessage
	if err := json.Unmarshal(data, &raw); err != nil {
		return err
	}
	decodeString := func(key string, dst *string) error {
		v, ok := raw[key]
		if !ok || strings.TrimSpace(string(v)) == "null" {
			return nil
		}
		return json.Unmarshal(v, dst)
	}
	decodeInt := func(key string, dst *int) error {
		v, ok := raw[key]
		if !ok || strings.TrimSpace(string(v)) == "null" {
			return nil
		}
		return json.Unmarshal(v, dst)
	}
	decodeList := func(key string, dst *string) error {
		v, ok := raw[key]
		if !ok {
			return nil
		}
		return decodeCSVOrArray(v, dst)
	}

	checks := []func() error{
		func() error { return decodeString("node_id", &c.NodeID) },
		func() error { return decodeList("peers", &c.Peers) },
		func() error { return decodeString("preferred_writer", &c.PreferredWriter) },
		func() error { return decodeList("kine_endpoints", &c.KineEndpoints) },
		func() error { return decodeString("pg_lease_key", &c.PGLeaseKey) },
		func() error { return decodeInt("pg_lease_ttl_secs", &c.PGLeaseTTLSecs) },
		func() error { return decodeString("pg_listen", &c.PGListen) },
		func() error { return decodeString("pg_zap_listen", &c.PGZapListen) },
		func() error { return decodeString("pg_read_listen", &c.PGReadListen) },
		func() error { return decodeList("sentinels", &c.Sentinels) },
		func() error { return decodeString("sentinel_name", &c.SentinelName) },
		func() error { return decodeString("kv_listen", &c.KVListen) },
		func() error { return decodeList("s3_hosts", &c.S3Hosts) },
		func() error { return decodeString("s3_listen", &c.S3Listen) },
		func() error { return decodeString("enso_listen", &c.EnsoListen) },
		func() error { return decodeString("zen_listen", &c.ZenListen) },
		func() error { return decodeString("kai_listen", &c.KaiListen) },
		func() error { return decodeList("enso_hosts", &c.EnsoHosts) },
		func() error { return decodeList("zen_hosts", &c.ZenHosts) },
		func() error { return decodeList("kai_hosts", &c.KaiHosts) },
		func() error { return decodeInt("interval_secs", &c.IntervalSecs) },
	}
	for _, fn := range checks {
		if err := fn(); err != nil {
			return err
		}
	}
	return nil
}

// PGWriterStatus reports the current authoritative PG18 writer lease decision.
type PGWriterStatus struct {
	Node     string `json:"node"`
	IP       string `json:"ip"`
	Target   string `json:"target"`
	Epoch    uint64 `json:"epoch"`
	Source   string `json:"source"`
	Degraded bool   `json:"degraded"`
}

// ListenerStatus reports a configured TCP forwarder listener and its current target.
type ListenerStatus struct {
	Name   string `json:"name"`
	Listen string `json:"listen"`
	Target string `json:"target"`
	Active bool   `json:"active"`
}

// Status is a JSON-serializable snapshot of the running HA failover proxy state.
type Status struct {
	Running   bool                      `json:"running"`
	Node      string                    `json:"node"`
	IP        string                    `json:"ip"`
	PGWriter  PGWriterStatus            `json:"pg_writer"`
	PGZap     string                    `json:"pg_zap"`
	PGRead    string                    `json:"pg_read"`
	KVMaster  string                    `json:"kv_master"`
	S3        string                    `json:"s3"`
	Enso      string                    `json:"enso"`
	Zen       string                    `json:"zen"`
	Kai       string                    `json:"kai"`
	Listeners map[string]ListenerStatus `json:"listeners"`
}

// Handle owns an active embedded HA failover proxy instance.
type Handle struct {
	cancel    context.CancelFunc
	wg        sync.WaitGroup
	running   atomic.Bool
	stopMu    sync.Mutex
	stopped   bool
	kineStore *KineLeaseStore

	selfNode string
	selfIP   string

	stateMu      sync.RWMutex
	lastDecision ElectorDecision

	pgFwd     *tcpForwarder
	pgZapFwd  *tcpForwarder
	pgReadFwd *tcpForwarder
	kvFwd     *tcpForwarder
	s3Fwd     *tcpForwarder
	ensoFwd   *tcpForwarder
	zenFwd    *tcpForwarder
	kaiFwd    *tcpForwarder
}

func parsePeers(spec string) []NodePeer {
	var peers []NodePeer
	for _, raw := range strings.Split(spec, ",") {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		if name, ip, ok := strings.Cut(raw, "="); ok {
			peers = append(peers, NodePeer{Name: strings.TrimSpace(name), IP: strings.TrimSpace(ip)})
		} else {
			peers = append(peers, NodePeer{Name: raw, IP: raw})
		}
	}
	return peers
}

func detectLocalNode(explicitNode string, peers []NodePeer) (string, string) {
	if explicitNode != "" {
		for _, p := range peers {
			if p.Name == explicitNode || p.IP == explicitNode {
				return p.Name, p.IP
			}
		}
	}
	if addrs, err := net.InterfaceAddrs(); err == nil {
		localIPs := make(map[string]struct{}, len(addrs))
		for _, a := range addrs {
			if ipNet, ok := a.(*net.IPNet); ok && ipNet.IP != nil {
				localIPs[ipNet.IP.String()] = struct{}{}
			}
		}
		for _, p := range peers {
			if _, ok := localIPs[p.IP]; ok {
				return p.Name, p.IP
			}
		}
	}
	if hn, err := os.Hostname(); err == nil {
		hn = strings.ToLower(strings.TrimSpace(hn))
		for _, p := range peers {
			if strings.EqualFold(p.Name, hn) || strings.HasPrefix(hn, strings.ToLower(p.Name)+".") {
				return p.Name, p.IP
			}
		}
	}
	return "", ""
}

func hostPortList(peers []NodePeer, port string) []string {
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		if p.IP != "" {
			out = append(out, net.JoinHostPort(p.IP, port))
		}
	}
	return out
}

func peerIPList(peers []NodePeer) []string {
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		if p.IP != "" {
			out = append(out, p.IP)
		}
	}
	return out
}

func splitCSV(s string) []string {
	var out []string
	for _, part := range strings.Split(s, ",") {
		part = strings.TrimSpace(part)
		if part != "" {
			out = append(out, part)
		}
	}
	return out
}

// Start launches the HA failover proxy in-process without installing OS signal
// handlers, returning a Handle for status inspection and graceful shutdown.
func Start(cfg Config) (*Handle, error) {
	if cfg.PGLeaseKey == "" {
		cfg.PGLeaseKey = defaultWriterLeaseKey
	}
	leaseTTL := defaultLeaseTTL
	if cfg.PGLeaseTTLSecs > 0 {
		leaseTTL = time.Duration(cfg.PGLeaseTTLSecs) * time.Second
	}
	interval := 2 * time.Second
	if cfg.IntervalSecs > 0 {
		interval = time.Duration(cfg.IntervalSecs) * time.Second
	}
	sentinelName := cfg.SentinelName
	if sentinelName == "" {
		sentinelName = "hanzo-kv"
	}

	peers := parsePeers(cfg.Peers)
	peerIPs := peerIPList(peers)
	selfNode, selfIP := detectLocalNode(cfg.NodeID, peers)
	kineEndpoints := splitCSV(cfg.KineEndpoints)

	log.Printf("[hanzo-ha-proxy] starting (node=%q ip=%q kine_2of3_cft=%s lease_key=%s ttl=%s)",
		selfNode, selfIP, cfg.KineEndpoints, cfg.PGLeaseKey, leaseTTL)

	sentinels := splitCSV(cfg.Sentinels)
	s3Hosts := splitCSV(cfg.S3Hosts)
	ensoHosts := splitCSV(cfg.EnsoHosts)
	if len(ensoHosts) == 0 {
		ensoHosts = hostPortList(peers, "8080")
	}
	zenHosts := splitCSV(cfg.ZenHosts)
	if len(zenHosts) == 0 {
		zenHosts = hostPortList(peers, "8081")
	}
	kaiHosts := splitCSV(cfg.KaiHosts)
	if len(kaiHosts) == 0 {
		kaiHosts = hostPortList(peers, "8082")
	}

	ctx, cancel := context.WithCancel(context.Background())

	var kineStore *KineLeaseStore
	var leaseStore LeaseStore
	if len(kineEndpoints) > 0 {
		kineStore = NewKineLeaseStore(kineEndpoints)
		leaseStore = kineStore
	}

	probePG := func(addr string) bool { return checkPGContext(ctx, addr) }
	probeHTTP := func(addr string) bool { return checkHTTPContext(ctx, addr) }
	probeTCP := func(addr string) bool { return checkTCPContext(ctx, addr) }

	elector := NewWriterElector(ElectorConfig{
		Store:         leaseStore,
		Key:           cfg.PGLeaseKey,
		SelfNode:      selfNode,
		SelfIP:        selfIP,
		PreferredNode: cfg.PreferredWriter,
		Peers:         peers,
		LeaseTTL:      leaseTTL,
		RenewInterval: defaultRenewInterval,
		ProbePG:       probePG,
	})

	pickZapForWriter := func(writerIP string) string {
		if writerIP != "" && probeTCP(net.JoinHostPort(writerIP, "9651")) {
			return net.JoinHostPort(writerIP, "9651")
		}
		for _, ip := range peerIPs {
			if probeTCP(net.JoinHostPort(ip, "9651")) {
				return net.JoinHostPort(ip, "9651")
			}
		}
		if writerIP != "" {
			return net.JoinHostPort(writerIP, "9651")
		}
		return ""
	}

	// Run initial target discovery concurrently before opening listeners.
	var (
		initDecision ElectorDecision
		initPGIP     string
		initPGTarget string
		initPGZap    string
		initPGRead   string
		initKV       string
		initS3       string
		initEnso     string
		initZen      string
		initKai      string
		initWG       sync.WaitGroup
	)

	if cfg.PGListen != "" || cfg.PGZapListen != "" || len(kineEndpoints) > 0 || len(peers) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initDecision = elector.Reconcile(ctx)
			initPGIP = initDecision.IP
			if initPGIP == "" && len(peerIPs) > 0 {
				initPGIP = peerIPs[0]
			}
			if initPGIP != "" {
				initPGTarget = net.JoinHostPort(initPGIP, "5432")
			}
			if cfg.PGZapListen != "" {
				initPGZap = pickZapForWriter(initPGIP)
			}
		}()
	}
	if cfg.PGReadListen != "" && len(peerIPs) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initPGRead = pickReadReplica("127.0.0.1:5432", peerIPs, probePG)
		}()
	}
	if cfg.KVListen != "" && len(sentinels) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initKV = querySentinelMasterContext(ctx, sentinels, sentinelName)
			if initKV == "" {
				initKV = "10.0.0.235:6380"
			}
		}()
	}
	if cfg.S3Listen != "" && len(s3Hosts) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initS3 = pickFirstHealthy(s3Hosts, probeHTTP)
			if initS3 == "" {
				initS3 = s3Hosts[0]
			}
		}()
	}
	if cfg.EnsoListen != "" && len(ensoHosts) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initEnso = pickFirstHealthy(ensoHosts, probeHTTP)
			if initEnso == "" {
				initEnso = ensoHosts[0]
			}
		}()
	}
	if cfg.ZenListen != "" && len(zenHosts) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initZen = pickFirstHealthy(zenHosts, probeHTTP)
			if initZen == "" {
				initZen = zenHosts[0]
			}
		}()
	}
	if cfg.KaiListen != "" && len(kaiHosts) > 0 {
		initWG.Add(1)
		go func() {
			defer initWG.Done()
			initKai = pickFirstHealthy(kaiHosts, probeHTTP)
			if initKai == "" {
				initKai = kaiHosts[0]
			}
		}()
	}
	initWG.Wait()

	if initPGRead == "" && initPGIP != "" {
		initPGRead = net.JoinHostPort(initPGIP, "5432")
	}

	log.Printf("[pg-writer] initial decision: node=%s ip=%s epoch=%d source=%s",
		initDecision.Node, initDecision.IP, initDecision.Epoch, initDecision.Source)

	h := &Handle{
		cancel:       cancel,
		kineStore:    kineStore,
		selfNode:     selfNode,
		selfIP:       selfIP,
		lastDecision: initDecision,
	}

	if cfg.PGListen != "" {
		h.pgFwd = newForwarder("pg-writer", cfg.PGListen, initPGTarget)
	}
	if cfg.PGZapListen != "" {
		h.pgZapFwd = newForwarder("pg-zap-writer", cfg.PGZapListen, initPGZap)
	}
	if cfg.PGReadListen != "" {
		h.pgReadFwd = newForwarder("pg-read-replica", cfg.PGReadListen, initPGRead)
	}
	if cfg.KVListen != "" {
		h.kvFwd = newForwarder("hanzo-kv-master", cfg.KVListen, initKV)
	}
	if cfg.S3Listen != "" {
		h.s3Fwd = newForwarder("s3-gateway", cfg.S3Listen, initS3)
	}
	if cfg.EnsoListen != "" {
		h.ensoFwd = newForwarder("ai-enso", cfg.EnsoListen, initEnso)
	}
	if cfg.ZenListen != "" {
		h.zenFwd = newForwarder("ai-zen", cfg.ZenListen, initZen)
	}
	if cfg.KaiListen != "" {
		h.kaiFwd = newForwarder("ai-kai", cfg.KaiListen, initKai)
	}

	type boundListener struct {
		fwd *tcpForwarder
		ln  net.Listener
	}
	var bound []boundListener
	cleanupBound := func() {
		for _, b := range bound {
			_ = b.ln.Close()
		}
		cancel()
		if kineStore != nil {
			kineStore.Close()
		}
	}

	// Bind required listeners synchronously so port conflicts fail Start immediately.
	for _, fwd := range []*tcpForwarder{h.pgFwd, h.pgZapFwd, h.kvFwd, h.s3Fwd} {
		if fwd == nil {
			continue
		}
		ln, err := fwd.bind()
		if err != nil {
			cleanupBound()
			return nil, fmt.Errorf("hanzo-ha-proxy: %w", err)
		}
		bound = append(bound, boundListener{fwd: fwd, ln: ln})
	}

	// Attempt synchronous bind for optional listeners; fall back to retry loop on transient errors.
	var retryOptional []*tcpForwarder
	for _, fwd := range []*tcpForwarder{h.pgReadFwd, h.ensoFwd, h.zenFwd, h.kaiFwd} {
		if fwd == nil {
			continue
		}
		ln, err := fwd.bind()
		if err == nil {
			bound = append(bound, boundListener{fwd: fwd, ln: ln})
		} else {
			log.Printf("[%s] initial listen %s failed (%v); will retry in background", fwd.name, fwd.listen, err)
			retryOptional = append(retryOptional, fwd)
		}
	}

	h.running.Store(true)

	// Start bound TCP listeners.
	for _, b := range bound {
		b := b
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			_ = b.fwd.serveListener(ctx, b.ln)
		}()
	}

	// Start retry loops for any optional listeners that failed initial bind.
	for _, fwd := range retryOptional {
		fwd := fwd
		h.wg.Add(1)
		go func() {
			defer h.wg.Done()
			fwd.serveWithRetry(ctx, 5*time.Second)
		}()
	}

	// Background consensus + health reconciliation loop.
	h.wg.Add(1)
	go func() {
		defer h.wg.Done()
		t := time.NewTicker(interval)
		defer t.Stop()
		lastEpoch := initDecision.Epoch
		lastNode := initDecision.Node
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
				if h.pgFwd != nil || h.pgZapFwd != nil || len(kineEndpoints) > 0 || len(peers) > 0 {
					dec := elector.Reconcile(ctx)
					if ctx.Err() != nil {
						return
					}
					h.stateMu.Lock()
					h.lastDecision = dec
					h.stateMu.Unlock()
					if dec.IP != "" {
						if dec.Epoch != lastEpoch || dec.Node != lastNode {
							log.Printf("[pg-writer] lease update: node=%s ip=%s epoch=%d source=%s degraded=%t",
								dec.Node, dec.IP, dec.Epoch, dec.Source, dec.KineDegraded)
							lastEpoch = dec.Epoch
							lastNode = dec.Node
						}
						if h.pgFwd != nil {
							h.pgFwd.setTarget(net.JoinHostPort(dec.IP, "5432"))
						}
						if h.pgZapFwd != nil {
							if zapTarget := pickZapForWriter(dec.IP); zapTarget != "" {
								h.pgZapFwd.setTarget(zapTarget)
							}
						}
					}
				}
				if ctx.Err() != nil {
					return
				}
				if h.pgReadFwd != nil && len(peerIPs) > 0 {
					if readTarget := pickReadReplica("127.0.0.1:5432", peerIPs, probePG); readTarget != "" {
						h.pgReadFwd.setTarget(readTarget)
					}
				}
				if ctx.Err() != nil {
					return
				}
				if h.kvFwd != nil && len(sentinels) > 0 {
					if kvMaster := querySentinelMasterContext(ctx, sentinels, sentinelName); kvMaster != "" {
						h.kvFwd.setTarget(kvMaster)
					}
				}
				if ctx.Err() != nil {
					return
				}
				if h.s3Fwd != nil && len(s3Hosts) > 0 {
					if s3Target := pickFirstHealthy(s3Hosts, probeHTTP); s3Target != "" {
						h.s3Fwd.setTarget(s3Target)
					}
				}
				if ctx.Err() != nil {
					return
				}
				if h.ensoFwd != nil && len(ensoHosts) > 0 {
					if target := pickFirstHealthy(ensoHosts, probeHTTP); target != "" {
						h.ensoFwd.setTarget(target)
					}
				}
				if ctx.Err() != nil {
					return
				}
				if h.zenFwd != nil && len(zenHosts) > 0 {
					if target := pickFirstHealthy(zenHosts, probeHTTP); target != "" {
						h.zenFwd.setTarget(target)
					}
				}
				if ctx.Err() != nil {
					return
				}
				if h.kaiFwd != nil && len(kaiHosts) > 0 {
					if target := pickFirstHealthy(kaiHosts, probeHTTP); target != "" {
						h.kaiFwd.setTarget(target)
					}
				}
			}
		}
	}()

	return h, nil
}

// Running reports whether the embedded HA failover proxy is currently active.
func (h *Handle) Running() bool {
	if h == nil {
		return false
	}
	return h.running.Load()
}

// Stop cancels all listeners, active connections, and reconciliation loops,
// waiting cleanly for goroutines and sockets to close.
func (h *Handle) Stop() {
	if h == nil {
		return
	}
	h.stopMu.Lock()
	if h.stopped {
		h.stopMu.Unlock()
		return
	}
	h.stopped = true
	h.running.Store(false)
	h.stopMu.Unlock()

	h.cancel()

	done := make(chan struct{})
	go func() {
		h.wg.Wait()
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
	}

	if h.kineStore != nil {
		h.kineStore.Close()
	}
}

// Status returns a JSON-serializable snapshot of the proxy's current targets,
// PG18 writer lease decision, and active listeners.
func (h *Handle) Status() Status {
	if h == nil {
		return Status{
			Running:   false,
			Listeners: map[string]ListenerStatus{},
		}
	}

	h.stateMu.RLock()
	dec := h.lastDecision
	h.stateMu.RUnlock()

	fwdTarget := func(f *tcpForwarder) string {
		if f == nil {
			return ""
		}
		return f.target()
	}

	pgTarget := fwdTarget(h.pgFwd)
	if pgTarget == "" && dec.IP != "" {
		pgTarget = net.JoinHostPort(dec.IP, "5432")
	}

	listeners := make(map[string]ListenerStatus, 8)
	addListener := func(key string, f *tcpForwarder) {
		if f != nil {
			listeners[key] = f.status()
		}
	}
	addListener("pg_writer", h.pgFwd)
	addListener("pg_zap", h.pgZapFwd)
	addListener("pg_read", h.pgReadFwd)
	addListener("kv_master", h.kvFwd)
	addListener("s3", h.s3Fwd)
	addListener("enso", h.ensoFwd)
	addListener("zen", h.zenFwd)
	addListener("kai", h.kaiFwd)

	return Status{
		Running: h.running.Load(),
		Node:    h.selfNode,
		IP:      h.selfIP,
		PGWriter: PGWriterStatus{
			Node:     dec.Node,
			IP:       dec.IP,
			Target:   pgTarget,
			Epoch:    dec.Epoch,
			Source:   dec.Source,
			Degraded: dec.KineDegraded,
		},
		PGZap:     fwdTarget(h.pgZapFwd),
		PGRead:    fwdTarget(h.pgReadFwd),
		KVMaster:  fwdTarget(h.kvFwd),
		S3:        fwdTarget(h.s3Fwd),
		Enso:      fwdTarget(h.ensoFwd),
		Zen:       fwdTarget(h.zenFwd),
		Kai:       fwdTarget(h.kaiFwd),
		Listeners: listeners,
	}
}
