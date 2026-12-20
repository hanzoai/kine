package quasar

import (
	"crypto/tls"
	"fmt"
	"net/url"
	"os"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/k3s-io/kine/pkg/drivers"
)

const (
	defaultDataDir           = "db/quasar"
	defaultHeartbeatInterval = 500 * time.Millisecond
	defaultRPCTimeout        = 5 * time.Second
	defaultCompactTimeout    = 10 * time.Second
	defaultCompactMinRetain  = 1000
	defaultMaxWALBytes       = 256 << 20 // 256 MiB WAL compaction ceiling
)

// PeerInfo identifies a Quasar cluster peer by its stable NodeID and ZAP TCP address.
type PeerInfo struct {
	ID   string
	Addr string
}

// Config holds parsed configuration for the Quasar kine backend driver.
type Config struct {
	DataDir           string
	NodeID            string
	ListenAddr        string
	AdvertiseAddr     string
	Peers             []PeerInfo
	Quorum            int
	HeartbeatInterval time.Duration
	LeaseTimeout      time.Duration
	RPCTimeout        time.Duration
	SyncWrites        bool
	CompactInterval   time.Duration
	CompactTimeout    time.Duration
	CompactMinRetain  int64
	MaxWALBytes       int64
	ServerTLS         *tls.Config
	ClientTLS         *tls.Config
}

// parseConfig parses a quasar:// DSN and drivers.Config into a validated Config.
//
// DSN format:
//
//	quasar://data-dir?node-id=node-1&listen=0.0.0.0:2380&peers=node-1@192.0.2.1:2380,node-2@192.0.2.2:2380,node-3@192.0.2.3:2380&quorum=2
//	quasar:///var/lib/kine-quasar?node-id=node-1&listen=0.0.0.0:2380&peers=...
func parseConfig(cfg *drivers.Config) (*Config, error) {
	dataDir, rawQuery, _ := strings.Cut(cfg.DataSourceName, "?")
	q, err := url.ParseQuery(rawQuery)
	if err != nil {
		return nil, fmt.Errorf("quasar: parse DSN query: %w", err)
	}

	if dataDir == "" {
		dataDir = defaultDataDir
	}

	nodeID := strings.TrimSpace(q.Get("node-id"))
	if nodeID == "" {
		hn, err := os.Hostname()
		if err != nil || hn == "" {
			hn = "node-0"
		}
		nodeID = hn
	}

	listenAddr := strings.TrimSpace(q.Get("listen"))
	if listenAddr == "" {
		listenAddr = strings.TrimSpace(cfg.PeerConfig.BindAddress)
	}

	advertiseAddr := strings.TrimSpace(q.Get("advertise"))
	if advertiseAddr == "" {
		advertiseAddr = strings.TrimSpace(cfg.PeerConfig.AdvertiseAddress)
	}

	peerMap := make(map[string]string)
	if rawPeers := strings.TrimSpace(q.Get("peers")); rawPeers != "" {
		for _, item := range strings.Split(rawPeers, ",") {
			item = strings.TrimSpace(item)
			if item == "" {
				continue
			}
			id, addr, ok := strings.Cut(item, "@")
			id = strings.TrimSpace(id)
			addr = strings.TrimSpace(addr)
			if !ok || id == "" || addr == "" {
				return nil, fmt.Errorf("quasar: invalid peer entry %q (expected id@host:port)", item)
			}
			peerMap[id] = addr
		}
	}

	if advertiseAddr == "" {
		if selfAddr, ok := peerMap[nodeID]; ok {
			advertiseAddr = selfAddr
		} else {
			advertiseAddr = listenAddr
		}
	}

	// Ensure self is represented in the peer table when running networked.
	if listenAddr != "" || len(peerMap) > 0 {
		if _, ok := peerMap[nodeID]; !ok {
			if advertiseAddr == "" {
				return nil, fmt.Errorf("quasar: node-id %q not present in peers and no listen/advertise address configured", nodeID)
			}
			peerMap[nodeID] = advertiseAddr
		}
	}

	peers := make([]PeerInfo, 0, len(peerMap))
	for id, addr := range peerMap {
		peers = append(peers, PeerInfo{ID: id, Addr: addr})
	}
	sort.Slice(peers, func(i, j int) bool { return peers[i].ID < peers[j].ID })

	quorum := 1
	if len(peers) > 1 {
		quorum = len(peers)/2 + 1
	}
	if rawQuorum := strings.TrimSpace(q.Get("quorum")); rawQuorum != "" {
		n, err := strconv.Atoi(rawQuorum)
		if err != nil || n < 1 {
			return nil, fmt.Errorf("quasar: invalid quorum %q: must be >= 1", rawQuorum)
		}
		quorum = n
	}
	maxNodes := len(peers)
	if maxNodes < 1 {
		maxNodes = 1
	}
	if quorum > maxNodes {
		return nil, fmt.Errorf("quasar: quorum %d exceeds cluster size %d", quorum, maxNodes)
	}

	hbInterval := defaultHeartbeatInterval
	if v := strings.TrimSpace(q.Get("heartbeat-interval")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("quasar: invalid heartbeat-interval %q", v)
		}
		hbInterval = d
	}

	leaseTimeout := 6 * hbInterval
	if v := strings.TrimSpace(q.Get("lease-timeout")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("quasar: invalid lease-timeout %q", v)
		}
		leaseTimeout = d
	}

	rpcTimeout := defaultRPCTimeout
	if v := strings.TrimSpace(q.Get("rpc-timeout")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("quasar: invalid rpc-timeout %q", v)
		}
		rpcTimeout = d
	}

	syncWrites := true
	if v := strings.TrimSpace(q.Get("sync")); v != "" {
		b, err := strconv.ParseBool(v)
		if err != nil {
			return nil, fmt.Errorf("quasar: invalid sync %q: %w", v, err)
		}
		syncWrites = b
	}

	compactInterval := cfg.CompactInterval
	if v := strings.TrimSpace(q.Get("compact-interval")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d < 0 {
			return nil, fmt.Errorf("quasar: invalid compact-interval %q", v)
		}
		compactInterval = d
	}

	compactTimeout := cfg.CompactTimeout
	if compactTimeout <= 0 {
		compactTimeout = defaultCompactTimeout
	}
	if v := strings.TrimSpace(q.Get("compact-timeout")); v != "" {
		d, err := time.ParseDuration(v)
		if err != nil || d <= 0 {
			return nil, fmt.Errorf("quasar: invalid compact-timeout %q", v)
		}
		compactTimeout = d
	}

	compactMinRetain := cfg.CompactMinRetain
	if compactMinRetain <= 0 {
		compactMinRetain = defaultCompactMinRetain
	}
	if v := strings.TrimSpace(q.Get("compact-min-retain")); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("quasar: invalid compact-min-retain %q", v)
		}
		compactMinRetain = n
	}

	maxWALBytes := int64(defaultMaxWALBytes)
	if v := strings.TrimSpace(q.Get("max-wal-bytes")); v != "" {
		n, err := strconv.ParseInt(v, 10, 64)
		if err != nil || n < 0 {
			return nil, fmt.Errorf("quasar: invalid max-wal-bytes %q", v)
		}
		maxWALBytes = n
	}

	certFile := strings.TrimSpace(q.Get("peer-cert"))
	if certFile == "" {
		certFile = cfg.BackendTLSConfig.CertFile
	}
	keyFile := strings.TrimSpace(q.Get("peer-key"))
	if keyFile == "" {
		keyFile = cfg.BackendTLSConfig.KeyFile
	}
	caFile := strings.TrimSpace(q.Get("peer-ca"))
	if caFile == "" {
		caFile = cfg.BackendTLSConfig.CAFile
	}

	clustered := len(peers) > 1 || listenAddr != ""
	serverTLS, clientTLS, err := buildPeerPurePQTLS(
		certFile,
		keyFile,
		caFile,
		cfg.BackendTLSConfig.SkipVerify,
		dataDir,
		nodeID,
		advertiseAddr,
		clustered,
	)
	if err != nil {
		return nil, err
	}

	return &Config{
		DataDir:           dataDir,
		NodeID:            nodeID,
		ListenAddr:        listenAddr,
		AdvertiseAddr:     advertiseAddr,
		Peers:             peers,
		Quorum:            quorum,
		HeartbeatInterval: hbInterval,
		LeaseTimeout:      leaseTimeout,
		RPCTimeout:        rpcTimeout,
		SyncWrites:        syncWrites,
		CompactInterval:   compactInterval,
		CompactTimeout:    compactTimeout,
		CompactMinRetain:  compactMinRetain,
		MaxWALBytes:       maxWALBytes,
		ServerTLS:         serverTLS,
		ClientTLS:         clientTLS,
	}, nil
}

func (c *Config) isClustered() bool {
	return len(c.Peers) > 1 || c.ListenAddr != ""
}

func (c *Config) remotePeers() []PeerInfo {
	out := make([]PeerInfo, 0, len(c.Peers))
	for _, p := range c.Peers {
		if p.ID != c.NodeID {
			out = append(out, p)
		}
	}
	return out
}

func (c *Config) peerAddr(id string) (string, bool) {
	for _, p := range c.Peers {
		if p.ID == id {
			return p.Addr, true
		}
	}
	return "", false
}
