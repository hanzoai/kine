package main

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"flag"
	"fmt"
	"log"
	"os"
	"strings"
	"time"

	"github.com/k3s-io/kine/pkg/drivers/quasar"
	clientv3 "go.etcd.io/etcd/client/v3"
)

func main() {
	var (
		etcdSnapshot  = flag.String("etcd-snapshot", "", "path to etcd v3 bbolt snapshot (.db) file")
		etcdEndpoints = flag.String("etcd-endpoints", "", "comma-separated live etcd v3 endpoints (e.g. https://127.0.0.1:2379)")
		etcdCACert    = flag.String("etcd-cacert", "", "CA certificate PEM for live etcd TLS")
		etcdCert      = flag.String("etcd-cert", "", "client certificate PEM for live etcd mTLS")
		etcdKey       = flag.String("etcd-key", "", "client private key PEM for live etcd mTLS")
		outDir        = flag.String("out-dir", "", "destination directory for Quasar WAL (kine.zap.log)")
		overwrite     = flag.Bool("overwrite", false, "overwrite existing non-empty kine.zap.log in --out-dir")
		timeout       = flag.Duration("timeout", 2*time.Minute, "timeout for live etcd export")

		genPQPKI  = flag.Bool("gen-pq-pki", false, "generate Pure-PQ FIPS 204 ML-DSA-65 CA and per-node peer certificates")
		pkiOutDir = flag.String("pki-out-dir", "", "output directory for generated ML-DSA-65 PKI files")
		peersFlag = flag.String("peers", "", "comma-separated node-id@host:port peer entries for --gen-pq-pki")
		validDays = flag.Int("valid-days", 3650, "certificate validity in days for --gen-pq-pki")
	)
	flag.Parse()

	if *genPQPKI {
		if err := runGenPQPKI(*pkiOutDir, *peersFlag, *validDays); err != nil {
			log.Fatal(err)
		}
		return
	}

	if *outDir == "" {
		log.Fatal("--out-dir is required (or pass --gen-pq-pki to generate ML-DSA-65 PKI)")
	}
	if (*etcdSnapshot == "" && *etcdEndpoints == "") || (*etcdSnapshot != "" && *etcdEndpoints != "") {
		log.Fatal("specify exactly one of --etcd-snapshot or --etcd-endpoints")
	}

	var (
		report *quasar.MigrateReport
		err    error
	)
	if *etcdSnapshot != "" {
		report, err = quasar.ImportEtcdSnapshot(*etcdSnapshot, *outDir, *overwrite)
	} else {
		tlsCfg, terr := loadEtcdTLS(*etcdCACert, *etcdCert, *etcdKey)
		if terr != nil {
			log.Fatalf("load etcd TLS: %v", terr)
		}
		ctx, cancel := context.WithTimeout(context.Background(), *timeout)
		defer cancel()
		report, err = quasar.ImportEtcdLive(ctx, clientv3.Config{
			Endpoints:   splitTrim(*etcdEndpoints),
			DialTimeout: 5 * time.Second,
			TLS:         tlsCfg,
		}, *outDir, *overwrite)
	}
	if err != nil {
		log.Fatalf("migration failed: %v", err)
	}

	fmt.Printf("QUASAR_MIGRATE_OK keys=%d/%d leased=%d rev=%d compact_rev=%d wal=%s bytes=%d sha256=%s elapsed=%s\n",
		report.SourceKeys,
		report.TargetKeys,
		report.LeasedKeys,
		report.CurrentRevision,
		report.CompactRevision,
		report.WALPath,
		report.WALBytes,
		report.TargetSHA256,
		report.Elapsed.Round(time.Millisecond),
	)
}

func runGenPQPKI(outDir, rawPeers string, validDays int) error {
	if outDir == "" {
		return fmt.Errorf("--pki-out-dir is required with --gen-pq-pki")
	}
	entries := splitTrim(rawPeers)
	if len(entries) == 0 {
		return fmt.Errorf("--peers (node-id@host:port,...) is required with --gen-pq-pki")
	}
	peers := make([]quasar.PeerInfo, 0, len(entries))
	for _, item := range entries {
		id, addr, ok := strings.Cut(item, "@")
		id = strings.TrimSpace(id)
		addr = strings.TrimSpace(addr)
		if !ok || id == "" || addr == "" {
			return fmt.Errorf("invalid peer entry %q (expected node-id@host:port)", item)
		}
		peers = append(peers, quasar.PeerInfo{ID: id, Addr: addr})
	}
	validFor := time.Duration(validDays) * 24 * time.Hour
	if err := quasar.GeneratePurePQPKI(outDir, peers, validFor); err != nil {
		return err
	}
	fmt.Printf("QUASAR_PQ_PKI_OK dir=%s nodes=%d algo=ML-DSA-65 valid_days=%d\n", outDir, len(peers), validDays)
	return nil
}

func loadEtcdTLS(caFile, certFile, keyFile string) (*tls.Config, error) {
	if caFile == "" && certFile == "" && keyFile == "" {
		return nil, nil
	}
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if caFile != "" {
		pemBytes, err := os.ReadFile(caFile)
		if err != nil {
			return nil, fmt.Errorf("read %s: %w", caFile, err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pemBytes) {
			return nil, fmt.Errorf("no valid CA certs in %s", caFile)
		}
		cfg.RootCAs = pool
	}
	if certFile != "" || keyFile != "" {
		if certFile == "" || keyFile == "" {
			return nil, fmt.Errorf("--etcd-cert and --etcd-key must be set together")
		}
		cert, err := tls.LoadX509KeyPair(certFile, keyFile)
		if err != nil {
			return nil, fmt.Errorf("load client keypair: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	return cfg, nil
}

func splitTrim(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}
