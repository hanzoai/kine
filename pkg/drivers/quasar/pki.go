package quasar

import (
	"crypto/mldsa"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"crypto/x509/pkix"
	"encoding/pem"
	"errors"
	"fmt"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/sirupsen/logrus"
	zaptransport "zap-proto.io/go/transport"
)

const (
	autoPQCertFile = "quasar-peer-mldsa65.crt"
	autoPQKeyFile  = "quasar-peer-mldsa65.key"
)

// GeneratePurePQPKI generates a FIPS 204 ML-DSA-65 cluster CA (ca.crt, ca.key)
// and per-node ML-DSA-65 mTLS certificates (<node-id>.crt, <node-id>.key) in
// outDir for Pure-PQ TLS 1.3 (MLKEM1024 + ML-DSA-65) peer replication.
func GeneratePurePQPKI(outDir string, nodes []PeerInfo, validFor time.Duration) error {
	if outDir == "" {
		return errors.New("quasar pki: outDir is required")
	}
	if len(nodes) == 0 {
		return errors.New("quasar pki: at least one peer is required")
	}
	if validFor <= 0 {
		validFor = 10 * 365 * 24 * time.Hour
	}
	if err := os.MkdirAll(outDir, 0o700); err != nil {
		return fmt.Errorf("quasar pki: mkdir %s: %w", outDir, err)
	}

	caKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		return fmt.Errorf("quasar pki: generate ML-DSA-65 CA key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	caTmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: "hanzo-quasar-pq-ca", Organization: []string{"Hanzo"}},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(validFor),
		KeyUsage:              x509.KeyUsageCertSign | x509.KeyUsageCRLSign,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	caDER, err := x509.CreateCertificate(rand.Reader, caTmpl, caTmpl, caKey.Public(), caKey)
	if err != nil {
		return fmt.Errorf("quasar pki: create CA certificate: %w", err)
	}
	caCert, err := x509.ParseCertificate(caDER)
	if err != nil {
		return fmt.Errorf("quasar pki: parse CA certificate: %w", err)
	}
	if err := writeCertAndKeyPEM(
		filepath.Join(outDir, "ca.crt"),
		filepath.Join(outDir, "ca.key"),
		caDER,
		caKey,
	); err != nil {
		return err
	}

	for _, peer := range nodes {
		if peer.ID == "" {
			return errors.New("quasar pki: peer node-id must not be empty")
		}
		leafKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
		if err != nil {
			return fmt.Errorf("quasar pki: generate ML-DSA-65 key for %s: %w", peer.ID, err)
		}
		leafSerial, err := randomSerial()
		if err != nil {
			return err
		}
		dnsNames, ipAddrs := peerSANs(peer.ID, peer.Addr)
		leafTmpl := &x509.Certificate{
			SerialNumber: leafSerial,
			Subject:      pkix.Name{CommonName: peer.ID, Organization: []string{"Hanzo"}},
			NotBefore:    now.Add(-5 * time.Minute),
			NotAfter:     now.Add(validFor),
			KeyUsage:     x509.KeyUsageDigitalSignature,
			ExtKeyUsage:  []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
			DNSNames:     dnsNames,
			IPAddresses:  ipAddrs,
		}
		leafDER, err := x509.CreateCertificate(rand.Reader, leafTmpl, caCert, leafKey.Public(), caKey)
		if err != nil {
			return fmt.Errorf("quasar pki: create leaf cert for %s: %w", peer.ID, err)
		}
		safeName := sanitizeFileComponent(peer.ID)
		if err := writeCertAndKeyPEM(
			filepath.Join(outDir, safeName+".crt"),
			filepath.Join(outDir, safeName+".key"),
			leafDER,
			leafKey,
		); err != nil {
			return err
		}
	}
	return nil
}

// buildPeerPurePQTLS builds Pure-PQ mTLS 1.3 (MLKEM1024 + ML-DSA-65) server and
// client TLS configurations for Quasar peer replication via zap-proto.io/go.
//
// When clustered without explicit CA/cert/key files, a persistent ML-DSA-65 node
// identity keypair is automatically generated under dataDir so all peer traffic
// remains 100% Pure-PQ mTLS 1.3 with zero plaintext fallback.
func buildPeerPurePQTLS(
	certFile, keyFile, caFile string,
	skipVerify bool,
	dataDir, nodeID, advertiseAddr string,
	clustered bool,
) (*tls.Config, *tls.Config, error) {
	if !clustered && certFile == "" && keyFile == "" && caFile == "" {
		return nil, nil, nil
	}

	if certFile != "" || keyFile != "" || caFile != "" {
		if certFile == "" || keyFile == "" || caFile == "" {
			return nil, nil, errors.New("quasar: peer TLS requires cert-file, key-file, and ca-file together")
		}
		cert, err := loadAndValidatePurePQCert(certFile, keyFile)
		if err != nil {
			return nil, nil, err
		}
		caPEM, err := os.ReadFile(caFile)
		if err != nil {
			return nil, nil, fmt.Errorf("quasar: read peer CA: %w", err)
		}
		pool, err := parsePurePQCAPool(caPEM, caFile)
		if err != nil {
			return nil, nil, err
		}

		serverBase := &tls.Config{
			Certificates: []tls.Certificate{cert},
			ClientCAs:    pool,
			ClientAuth:   tls.RequireAndVerifyClientCert,
		}
		clientBase := &tls.Config{
			Certificates:       []tls.Certificate{cert},
			RootCAs:            pool,
			InsecureSkipVerify: skipVerify,
		}
		if skipVerify {
			serverBase.ClientAuth = tls.RequireAnyClientCert
		}
		return zaptransport.PurePQTLSConfig(serverBase), zaptransport.PurePQTLSConfig(clientBase), nil
	}

	// Clustered mode without external PKI: auto-provision persistent ML-DSA-65
	// identity and enforce Pure-PQ mTLS 1.3 (MLKEM1024 + mutual ML-DSA-65 certs).
	cert, err := ensureAutoPurePQCert(dataDir, nodeID, advertiseAddr)
	if err != nil {
		return nil, nil, err
	}
	logrus.Infof("quasar[%s]: peer transport using auto-provisioned Pure-PQ mTLS 1.3 (MLKEM1024 + ML-DSA-65); supply --ca-file/--cert-file/--key-file for CA-pinned production mTLS", nodeID)

	serverBase := &tls.Config{
		Certificates: []tls.Certificate{cert},
		ClientAuth:   tls.RequireAnyClientCert,
	}
	clientBase := &tls.Config{
		Certificates:       []tls.Certificate{cert},
		InsecureSkipVerify: true,
	}
	return zaptransport.PurePQTLSConfig(serverBase), zaptransport.PurePQTLSConfig(clientBase), nil
}

func loadAndValidatePurePQCert(certFile, keyFile string) (tls.Certificate, error) {
	cert, err := tls.LoadX509KeyPair(certFile, keyFile)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("quasar: load peer TLS keypair: %w", err)
	}
	if len(cert.Certificate) == 0 {
		return tls.Certificate{}, fmt.Errorf("quasar: empty certificate chain in %s: %w", certFile, zaptransport.ErrPurePQRequired)
	}
	for i, der := range cert.Certificate {
		parsed, err := x509.ParseCertificate(der)
		if err != nil {
			return tls.Certificate{}, fmt.Errorf("quasar: parse peer certificate[%d]: %w", i, err)
		}
		if i == 0 {
			cert.Leaf = parsed
		}
		if !zaptransport.IsPQCert(parsed) {
			return tls.Certificate{}, fmt.Errorf("quasar: peer certificate[%d] uses %v/%v (ML-DSA required): %w",
				i, parsed.PublicKeyAlgorithm, parsed.SignatureAlgorithm, zaptransport.ErrPurePQRequired)
		}
	}
	return cert, nil
}

func parsePurePQCAPool(caPEM []byte, caFile string) (*x509.CertPool, error) {
	pool := x509.NewCertPool()
	var count int
	rest := caPEM
	for len(rest) > 0 {
		var block *pem.Block
		block, rest = pem.Decode(rest)
		if block == nil {
			break
		}
		if block.Type != "CERTIFICATE" {
			continue
		}
		cert, err := x509.ParseCertificate(block.Bytes)
		if err != nil {
			return nil, fmt.Errorf("quasar: parse peer CA %s: %w", caFile, err)
		}
		if !zaptransport.IsPQCert(cert) {
			return nil, fmt.Errorf("quasar: peer CA %s uses %v/%v (ML-DSA required): %w",
				caFile, cert.PublicKeyAlgorithm, cert.SignatureAlgorithm, zaptransport.ErrPurePQRequired)
		}
		pool.AddCert(cert)
		count++
	}
	if count == 0 {
		return nil, fmt.Errorf("quasar: peer CA %s contains no valid ML-DSA certificates", caFile)
	}
	return pool, nil
}

func ensureAutoPurePQCert(dataDir, nodeID, advertiseAddr string) (tls.Certificate, error) {
	if dataDir != "" {
		certPath := filepath.Join(dataDir, autoPQCertFile)
		keyPath := filepath.Join(dataDir, autoPQKeyFile)
		if _, err := os.Stat(certPath); err == nil {
			if cert, lerr := loadAndValidatePurePQCert(certPath, keyPath); lerr == nil {
				if cert.Leaf != nil && time.Now().Before(cert.Leaf.NotAfter.Add(-24*time.Hour)) {
					return cert, nil
				}
			}
		}
		if err := os.MkdirAll(dataDir, 0o700); err != nil {
			return tls.Certificate{}, fmt.Errorf("quasar: mkdir %s for PQ peer identity: %w", dataDir, err)
		}
	}

	priv, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("quasar: generate ML-DSA-65 peer key: %w", err)
	}
	serial, err := randomSerial()
	if err != nil {
		return tls.Certificate{}, err
	}
	now := time.Now().UTC()
	dnsNames, ipAddrs := peerSANs(nodeID, advertiseAddr)
	tmpl := &x509.Certificate{
		SerialNumber:          serial,
		Subject:               pkix.Name{CommonName: nodeID, Organization: []string{"Hanzo"}},
		NotBefore:             now.Add(-5 * time.Minute),
		NotAfter:              now.Add(10 * 365 * 24 * time.Hour),
		KeyUsage:              x509.KeyUsageDigitalSignature | x509.KeyUsageCertSign,
		ExtKeyUsage:           []x509.ExtKeyUsage{x509.ExtKeyUsageServerAuth, x509.ExtKeyUsageClientAuth},
		DNSNames:              dnsNames,
		IPAddresses:           ipAddrs,
		BasicConstraintsValid: true,
		IsCA:                  true,
	}
	der, err := x509.CreateCertificate(rand.Reader, tmpl, tmpl, priv.Public(), priv)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("quasar: create ML-DSA-65 self-signed peer cert: %w", err)
	}
	leaf, err := x509.ParseCertificate(der)
	if err != nil {
		return tls.Certificate{}, fmt.Errorf("quasar: parse generated ML-DSA-65 cert: %w", err)
	}

	if dataDir != "" {
		certPath := filepath.Join(dataDir, autoPQCertFile)
		keyPath := filepath.Join(dataDir, autoPQKeyFile)
		if err := writeCertAndKeyPEM(certPath, keyPath, der, priv); err != nil {
			return tls.Certificate{}, err
		}
	}

	return tls.Certificate{
		Certificate: [][]byte{der},
		PrivateKey:  priv,
		Leaf:        leaf,
	}, nil
}

func writeCertAndKeyPEM(certPath, keyPath string, certDER []byte, key *mldsa.PrivateKey) error {
	keyDER, err := x509.MarshalPKCS8PrivateKey(key)
	if err != nil {
		return fmt.Errorf("quasar pki: marshal ML-DSA-65 private key: %w", err)
	}
	certPEM := pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: certDER})
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PRIVATE KEY", Bytes: keyDER})

	if err := os.WriteFile(certPath, certPEM, 0o644); err != nil {
		return fmt.Errorf("quasar pki: write %s: %w", certPath, err)
	}
	if err := os.WriteFile(keyPath, keyPEM, 0o600); err != nil {
		return fmt.Errorf("quasar pki: write %s: %w", keyPath, err)
	}
	return nil
}

func randomSerial() (*big.Int, error) {
	limit := new(big.Int).Lsh(big.NewInt(1), 128)
	n, err := rand.Int(rand.Reader, limit)
	if err != nil {
		return nil, fmt.Errorf("quasar pki: generate serial: %w", err)
	}
	if n.Sign() <= 0 {
		n.SetInt64(1)
	}
	return n, nil
}

func peerSANs(nodeID, addr string) ([]string, []net.IP) {
	dnsSet := map[string]struct{}{"localhost": {}}
	ipList := []net.IP{net.ParseIP("127.0.0.1"), net.ParseIP("::1")}
	ipSeen := map[string]struct{}{"127.0.0.1": {}, "::1": {}}

	addHost := func(h string) {
		h = strings.TrimSpace(h)
		if h == "" {
			return
		}
		if ip := net.ParseIP(h); ip != nil {
			if _, ok := ipSeen[ip.String()]; !ok {
				ipSeen[ip.String()] = struct{}{}
				ipList = append(ipList, ip)
			}
			return
		}
		dnsSet[h] = struct{}{}
	}

	addHost(nodeID)
	if addr != "" {
		if host, _, err := net.SplitHostPort(addr); err == nil {
			addHost(host)
		} else {
			addHost(addr)
		}
	}

	dnsNames := make([]string, 0, len(dnsSet))
	for d := range dnsSet {
		dnsNames = append(dnsNames, d)
	}
	return dnsNames, ipList
}

func sanitizeFileComponent(s string) string {
	var b strings.Builder
	for _, r := range s {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('_')
		}
	}
	if b.Len() == 0 {
		return "node"
	}
	return b.String()
}
