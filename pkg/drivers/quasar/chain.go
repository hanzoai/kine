package quasar

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/k3s-io/kine/pkg/metrics"
	"github.com/sirupsen/logrus"
)

const (
	DefaultBeneficiary     = "hanzo-corp"
	DefaultChainRPC        = "http://127.0.0.1:9630/v1/chain/hanzo/rpc"
	CloudOpsPrefix         = "/hanzo/cloud/ops/"
	CloudStatePrefix       = "/hanzo/cloud/state/"
	AIMiningReceiptsPrefix = "/hanzo/cloud/receipts/ai/"
	ChainAnchorsPrefix     = "/hanzo/chain/anchors/"
)

// CloudChainOpIn is the request accepted by POST /chain/ops to commit a cloud
// operation, cloud state mutation, or Hanzo Corp AI mining proof receipt into
// the Quasar blockchain-kine quorum.
type CloudChainOpIn struct {
	Kind             string `json:"kind"` // "ai.mining_proof" | "cloud.op" | "cloud.state"
	Beneficiary      string `json:"beneficiary,omitempty"`
	Org              string `json:"org,omitempty"`
	Actor            string `json:"actor,omitempty"`
	Action           string `json:"action,omitempty"`
	Method           string `json:"method,omitempty"`
	Path             string `json:"path,omitempty"`
	Status           int    `json:"status,omitempty"`
	Model            string `json:"model,omitempty"`
	Provider         string `json:"provider,omitempty"`
	PromptTokens     int64  `json:"promptTokens,omitempty"`
	CompletionTokens int64  `json:"completionTokens,omitempty"`
	ComputeUnits     int64  `json:"computeUnits,omitempty"`
	USD              string `json:"usd,omitempty"`
	CostUSD          string `json:"costUsd,omitempty"`
	PaidBy           string `json:"paidBy,omitempty"`
	UsageRef         string `json:"usageRef,omitempty"`
	RequestID        string `json:"requestId,omitempty"`
	InputHash        string `json:"inputHash,omitempty"`
	OutputHash       string `json:"outputHash,omitempty"`
	StateKey         string `json:"stateKey,omitempty"`
	StateValue       string `json:"stateValue,omitempty"`
}

// CloudChainReceipt is the durable, hash-chained on-chain record stored inside
// Quasar MVCC for every cloud operation and Hanzo Corp AI mining proof.
type CloudChainReceipt struct {
	ID               string `json:"id"`
	Kind             string `json:"kind"`
	Beneficiary      string `json:"beneficiary"`
	ProducerNode     string `json:"producerNode"`
	Org              string `json:"org,omitempty"`
	Actor            string `json:"actor,omitempty"`
	Action           string `json:"action,omitempty"`
	Method           string `json:"method,omitempty"`
	Path             string `json:"path,omitempty"`
	Status           int    `json:"status,omitempty"`
	Model            string `json:"model,omitempty"`
	Provider         string `json:"provider,omitempty"`
	PromptTokens     int64  `json:"promptTokens,omitempty"`
	CompletionTokens int64  `json:"completionTokens,omitempty"`
	ComputeUnits     int64  `json:"computeUnits,omitempty"`
	USD              string `json:"usd,omitempty"`
	CostUSD          string `json:"costUsd,omitempty"`
	PaidBy           string `json:"paidBy,omitempty"`
	UsageRef         string `json:"usageRef,omitempty"`
	RequestID        string `json:"requestId,omitempty"`
	InputHash        string `json:"inputHash,omitempty"`
	OutputHash       string `json:"outputHash,omitempty"`
	StateKey         string `json:"stateKey,omitempty"`
	StateValue       string `json:"stateValue,omitempty"`
	KineRevision     int64  `json:"kineRevision"`
	QuasarTerm       uint64 `json:"quasarTerm"`
	PrevReceiptHash  string `json:"prevReceiptHash"`
	ReceiptHash      string `json:"receiptHash"`
	StateHash        string `json:"stateHash"`
	RecordedAt       string `json:"recordedAt"`
}

// ChainHeadView summarizes live blockchain-kine consensus state and collected
// Hanzo Corp AI mining proof receipts.
type ChainHeadView struct {
	NodeID                string `json:"nodeId"`
	WriterID              string `json:"writerId"`
	HasQuorum             bool   `json:"hasQuorum"`
	QuasarTerm            uint64 `json:"quasarTerm"`
	Revision              int64  `json:"revision"`
	StateHash             string `json:"stateHash"`
	Beneficiary           string `json:"beneficiary"`
	ReceiptCount          int64  `json:"receiptCount"`
	AIProofCount          int64  `json:"aiProofCount"`
	CloudOpCount          int64  `json:"cloudOpCount"`
	CloudStateCount       int64  `json:"cloudStateCount"`
	TotalPromptTokens     int64  `json:"totalPromptTokens"`
	TotalCompletionTokens int64  `json:"totalCompletionTokens"`
	TotalComputeUnits     int64  `json:"totalComputeUnits"`
	LastReceiptHash       string `json:"lastReceiptHash"`
	ChainRPC              string `json:"chainRpc,omitempty"`
	LastAnchorBlock       string `json:"lastAnchorBlock,omitempty"`
	LastAnchorRevision    int64  `json:"lastAnchorRevision,omitempty"`
	LastAnchorHash        string `json:"lastAnchorHash,omitempty"`
}

type chainAnchorRecord struct {
	KineRevision    int64  `json:"kineRevision"`
	QuasarTerm      uint64 `json:"quasarTerm"`
	StateHash       string `json:"stateHash"`
	LastReceiptHash string `json:"lastReceiptHash"`
	AIProofCount    int64  `json:"aiProofCount"`
	CloudOpCount    int64  `json:"cloudOpCount"`
	Beneficiary     string `json:"beneficiary"`
	ChainBlockHex   string `json:"chainBlockHex"`
	AnchoredAt      string `json:"anchoredAt"`
}

// ComputeReceiptHash computes the deterministic SHA-256 commitment for r
// (independent of KineRevision/StateHash assigned on commit so both pre-commit
// and post-commit verification match identically).
func ComputeReceiptHash(r *CloudChainReceipt) string {
	h := sha256.New()
	writeLP := func(s string) {
		var lenBuf [4]byte
		binary.BigEndian.PutUint32(lenBuf[:], uint32(len(s)))
		_, _ = h.Write(lenBuf[:])
		_, _ = h.Write([]byte(s))
	}
	writeI64 := func(v int64) {
		var b [8]byte
		binary.BigEndian.PutUint64(b[:], uint64(v))
		_, _ = h.Write(b[:])
	}
	writeLP("HANZO:KINE:RECEIPT:V1")
	writeLP(r.ID)
	writeLP(r.Kind)
	writeLP(r.Beneficiary)
	writeLP(r.ProducerNode)
	writeLP(r.Org)
	writeLP(r.Actor)
	writeLP(r.Action)
	writeLP(r.Method)
	writeLP(r.Path)
	writeI64(int64(r.Status))
	writeLP(r.Model)
	writeLP(r.Provider)
	writeI64(r.PromptTokens)
	writeI64(r.CompletionTokens)
	writeI64(r.ComputeUnits)
	writeLP(r.USD)
	writeLP(r.CostUSD)
	writeLP(r.PaidBy)
	writeLP(r.UsageRef)
	writeLP(r.RequestID)
	writeLP(r.InputHash)
	writeLP(r.OutputHash)
	writeLP(r.StateKey)
	writeLP(r.StateValue)
	writeLP(r.PrevReceiptHash)
	writeLP(r.RecordedAt)
	return hex.EncodeToString(h.Sum(nil))
}

func computeEntryStateHash(prev [32]byte, rev int64, term uint64, key string, value []byte, deleted bool) [32]byte {
	valHash := sha256.Sum256(value)
	h := sha256.New()
	_, _ = h.Write([]byte("HANZO:KINE:STATE:V1"))
	_, _ = h.Write(prev[:])
	var buf [17]byte
	binary.BigEndian.PutUint64(buf[0:8], uint64(rev))
	binary.BigEndian.PutUint64(buf[8:16], term)
	if deleted {
		buf[16] = 1
	}
	_, _ = h.Write(buf[:])
	_, _ = h.Write([]byte(key))
	_, _ = h.Write(valHash[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

type chainLedger struct {
	backend     *Backend
	beneficiary string
	chainRPC    string

	mu              sync.Mutex
	seq             int64
	lastReceiptHash string
	lastAnchorBlock string
	lastAnchorRev   int64
	lastAnchorHash  string
}

func newChainLedger(b *Backend) *chainLedger {
	beneficiary := strings.TrimSpace(os.Getenv("HANZO_CORP_BENEFICIARY"))
	if beneficiary == "" {
		beneficiary = DefaultBeneficiary
	}
	chainRPC := strings.TrimSpace(os.Getenv("HANZO_KINE_CHAIN_RPC"))
	if chainRPC == "" {
		chainRPC = DefaultChainRPC
	}
	return &chainLedger{
		backend:     b,
		beneficiary: beneficiary,
		chainRPC:    chainRPC,
	}
}

func (l *chainLedger) registerHTTP() {
	metrics.RegisterHandler("/chain/head", http.HandlerFunc(l.handleHead))
	metrics.RegisterHandler("/chain/ops", http.HandlerFunc(l.handleOps))
	metrics.RegisterHandler("/chain/receipts", http.HandlerFunc(l.handleReceipts))
	metrics.RegisterHandler("/chain/verify", http.HandlerFunc(l.handleVerify))
}

// StartAnchorLoop runs a non-blocking periodic checkpoint anchor to hanzod
// JSON-RPC whenever new Quasar revisions have been committed by this writer.
func (l *chainLedger) StartAnchorLoop(ctx context.Context) {
	if l.chainRPC == "" || strings.EqualFold(l.chainRPC, "off") {
		return
	}
	ticker := time.NewTicker(30 * time.Second)
	defer ticker.Stop()
	client := &http.Client{Timeout: 3 * time.Second}

	for {
		select {
		case <-ctx.Done():
			return
		case <-l.backend.closed:
			return
		case <-ticker.C:
			l.maybeAnchor(ctx, client)
		}
	}
}

func (l *chainLedger) maybeAnchor(ctx context.Context, client *http.Client) {
	nodeID, writerID, hasQuorum, term, rev := l.backend.ClusterStatus()
	if !hasQuorum || writerID != nodeID {
		return
	}
	l.mu.Lock()
	alreadyAnchored := rev <= l.lastAnchorRev
	l.mu.Unlock()
	if alreadyAnchored || rev == 0 {
		return
	}

	reqBody := []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, l.chainRPC, bytes.NewReader(reqBody))
	if err != nil {
		return
	}
	req.Header.Set("Content-Type", "application/json")
	resp, err := client.Do(req)
	if err != nil {
		return
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4096))
	if err != nil || resp.StatusCode >= 300 {
		return
	}
	var rpcResp struct {
		Result string `json:"result"`
	}
	if err := json.Unmarshal(body, &rpcResp); err != nil || rpcResp.Result == "" {
		return
	}

	head := l.headView(ctx)
	anchor := chainAnchorRecord{
		KineRevision:    rev,
		QuasarTerm:      term,
		StateHash:       head.StateHash,
		LastReceiptHash: head.LastReceiptHash,
		AIProofCount:    head.AIProofCount,
		CloudOpCount:    head.CloudOpCount,
		Beneficiary:     l.beneficiary,
		ChainBlockHex:   rpcResp.Result,
		AnchoredAt:      time.Now().UTC().Format(time.RFC3339Nano),
	}
	raw, err := json.Marshal(anchor)
	if err != nil {
		return
	}
	key := fmt.Sprintf("%s%020d", ChainAnchorsPrefix, rev)
	if _, err := l.backend.Create(ctx, key, raw, 0); err != nil {
		logrus.Debugf("quasar[%s]: chain anchor write failed: %v", nodeID, err)
		return
	}
	sum := sha256.Sum256(raw)
	l.mu.Lock()
	l.lastAnchorBlock = rpcResp.Result
	l.lastAnchorRev = rev
	l.lastAnchorHash = hex.EncodeToString(sum[:])
	l.mu.Unlock()
}

// CommitOp commits a CloudChainOpIn durably through Quasar consensus and returns
// the resulting hash-chained receipt.
func (l *chainLedger) CommitOp(ctx context.Context, in CloudChainOpIn) (*CloudChainReceipt, error) {
	kind := strings.TrimSpace(in.Kind)
	if kind == "" {
		if in.Model != "" || in.PromptTokens > 0 || in.CompletionTokens > 0 || in.ComputeUnits > 0 {
			kind = "ai.mining_proof"
		} else if in.StateKey != "" {
			kind = "cloud.state"
		} else {
			kind = "cloud.op"
		}
	}
	beneficiary := strings.TrimSpace(in.Beneficiary)
	if beneficiary == "" {
		beneficiary = l.beneficiary
	}
	computeUnits := in.ComputeUnits
	if computeUnits == 0 && (in.PromptTokens > 0 || in.CompletionTokens > 0) {
		computeUnits = in.PromptTokens + in.CompletionTokens
	}

	l.mu.Lock()
	l.seq++
	seq := l.seq
	prevHash := l.lastReceiptHash
	l.mu.Unlock()

	if prevHash == "" {
		// Rehydrate tip from durable Quasar WAL if this node just booted.
		if last := l.latestReceiptFromStore(ctx); last != nil {
			prevHash = last.ReceiptHash
		}
	}

	now := time.Now().UTC()
	id := fmt.Sprintf("%d-%06d", now.UnixNano(), seq)
	rcpt := &CloudChainReceipt{
		ID:               id,
		Kind:             kind,
		Beneficiary:      beneficiary,
		ProducerNode:     l.backend.cfg.NodeID,
		Org:              strings.TrimSpace(in.Org),
		Actor:            strings.TrimSpace(in.Actor),
		Action:           strings.TrimSpace(in.Action),
		Method:           strings.TrimSpace(in.Method),
		Path:             strings.TrimSpace(in.Path),
		Status:           in.Status,
		Model:            strings.TrimSpace(in.Model),
		Provider:         strings.TrimSpace(in.Provider),
		PromptTokens:     in.PromptTokens,
		CompletionTokens: in.CompletionTokens,
		ComputeUnits:     computeUnits,
		USD:              strings.TrimSpace(in.USD),
		CostUSD:          strings.TrimSpace(in.CostUSD),
		PaidBy:           strings.TrimSpace(in.PaidBy),
		UsageRef:         strings.TrimSpace(in.UsageRef),
		RequestID:        strings.TrimSpace(in.RequestID),
		InputHash:        strings.TrimSpace(in.InputHash),
		OutputHash:       strings.TrimSpace(in.OutputHash),
		StateKey:         strings.TrimSpace(in.StateKey),
		StateValue:       in.StateValue,
		PrevReceiptHash:  prevHash,
		RecordedAt:       now.Format(time.RFC3339Nano),
	}
	rcpt.ReceiptHash = ComputeReceiptHash(rcpt)

	var key string
	switch kind {
	case "ai.mining_proof":
		key = AIMiningReceiptsPrefix + id
	case "cloud.state":
		clean := strings.TrimLeft(rcpt.StateKey, "/")
		if clean == "" {
			clean = id
		}
		key = CloudStatePrefix + clean
	default:
		key = CloudOpsPrefix + id
	}

	payload, err := json.Marshal(rcpt)
	if err != nil {
		return nil, err
	}

	var rev int64
	if kind == "cloud.state" {
		// Upsert for cloud state keys so state keys remain current while every
		// revision stays hash-chained in the Quasar MVCC WAL.
		_, existing, gerr := l.backend.Get(ctx, key, 0, false)
		if gerr == nil && existing != nil {
			rev, _, _, err = l.backend.Update(ctx, key, payload, existing.ModRevision, 0)
		} else {
			rev, err = l.backend.Create(ctx, key, payload, 0)
		}
	} else {
		rev, err = l.backend.Create(ctx, key, payload, 0)
	}
	if err != nil {
		return nil, err
	}

	_, _, _, term, _ := l.backend.ClusterStatus()
	rcpt.KineRevision = rev
	rcpt.QuasarTerm = term
	rcpt.StateHash = l.backend.store.StateHashHex()

	l.mu.Lock()
	l.lastReceiptHash = rcpt.ReceiptHash
	l.mu.Unlock()
	return rcpt, nil
}

func prefixRangeEnd(prefix string) string {
	b := []byte(prefix)
	for i := len(b) - 1; i >= 0; i-- {
		if b[i] < 0xff {
			b[i]++
			return string(b[:i+1])
		}
	}
	return "\x00"
}

func (l *chainLedger) listReceipts(ctx context.Context, prefix string, limit int) ([]CloudChainReceipt, error) {
	if prefix == "" {
		prefix = "/hanzo/cloud/"
	}
	_, kvs, err := l.backend.List(ctx, prefix, prefixRangeEnd(prefix), 0, 0, false)
	if err != nil {
		return nil, err
	}
	out := make([]CloudChainReceipt, 0, len(kvs))
	for _, kv := range kvs {
		var r CloudChainReceipt
		if err := json.Unmarshal(kv.Value, &r); err != nil {
			continue
		}
		if r.KineRevision == 0 {
			r.KineRevision = kv.ModRevision
		}
		out = append(out, r)
	}
	// Sort newest-first by KineRevision.
	for i := 0; i < len(out); i++ {
		for j := i + 1; j < len(out); j++ {
			if out[j].KineRevision > out[i].KineRevision {
				out[i], out[j] = out[j], out[i]
			}
		}
	}
	if limit > 0 && len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func (l *chainLedger) latestReceiptFromStore(ctx context.Context) *CloudChainReceipt {
	list, err := l.listReceipts(ctx, "/hanzo/cloud/", 1)
	if err != nil || len(list) == 0 {
		return nil
	}
	return &list[0]
}

func (l *chainLedger) headView(ctx context.Context) ChainHeadView {
	nodeID, writerID, hasQuorum, term, rev := l.backend.ClusterStatus()
	receipts, _ := l.listReceipts(ctx, "/hanzo/cloud/", 0)
	var aiCount, opCount, stateCount, promptTok, compTok, computeUnits int64
	lastHash := ""
	for i := range receipts {
		r := &receipts[i]
		if i == 0 {
			lastHash = r.ReceiptHash
		}
		switch r.Kind {
		case "ai.mining_proof":
			aiCount++
		case "cloud.state":
			stateCount++
		default:
			opCount++
		}
		promptTok += r.PromptTokens
		compTok += r.CompletionTokens
		computeUnits += r.ComputeUnits
	}
	l.mu.Lock()
	anchorBlock := l.lastAnchorBlock
	anchorRev := l.lastAnchorRev
	anchorHash := l.lastAnchorHash
	if lastHash == "" {
		lastHash = l.lastReceiptHash
	}
	l.mu.Unlock()

	return ChainHeadView{
		NodeID:                nodeID,
		WriterID:              writerID,
		HasQuorum:             hasQuorum,
		QuasarTerm:            term,
		Revision:              rev,
		StateHash:             l.backend.store.StateHashHex(),
		Beneficiary:           l.beneficiary,
		ReceiptCount:          int64(len(receipts)),
		AIProofCount:          aiCount,
		CloudOpCount:          opCount,
		CloudStateCount:       stateCount,
		TotalPromptTokens:     promptTok,
		TotalCompletionTokens: compTok,
		TotalComputeUnits:     computeUnits,
		LastReceiptHash:       lastHash,
		ChainRPC:              l.chainRPC,
		LastAnchorBlock:       anchorBlock,
		LastAnchorRevision:    anchorRev,
		LastAnchorHash:        anchorHash,
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func (l *chainLedger) handleHead(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	writeJSON(w, http.StatusOK, l.headView(r.Context()))
}

func (l *chainLedger) handleOps(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodPost {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "POST required"})
		return
	}
	var in CloudChainOpIn
	if err := json.NewDecoder(io.LimitReader(r.Body, 1<<20)).Decode(&in); err != nil {
		writeJSON(w, http.StatusBadRequest, map[string]string{"error": fmt.Sprintf("invalid JSON: %v", err)})
		return
	}
	rcpt, err := l.CommitOp(r.Context(), in)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, rcpt)
}

func (l *chainLedger) handleReceipts(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	prefix := r.URL.Query().Get("prefix")
	limit := 50
	if raw := r.URL.Query().Get("limit"); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 && n <= 1000 {
			limit = n
		}
	}
	receipts, err := l.listReceipts(r.Context(), prefix, limit)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"beneficiary": l.beneficiary,
		"count":       len(receipts),
		"stateHash":   l.backend.store.StateHashHex(),
		"receipts":    receipts,
	})
}

func (l *chainLedger) handleVerify(w http.ResponseWriter, r *http.Request) {
	if r.Method != http.MethodGet {
		writeJSON(w, http.StatusMethodNotAllowed, map[string]string{"error": "GET required"})
		return
	}
	receipts, err := l.listReceipts(r.Context(), "/hanzo/cloud/", 0)
	if err != nil {
		writeJSON(w, http.StatusServiceUnavailable, map[string]string{"error": err.Error()})
		return
	}
	// Verify every receipt's deterministic SHA-256 commitment.
	invalid := 0
	for i := range receipts {
		expected := ComputeReceiptHash(&receipts[i])
		if expected != receipts[i].ReceiptHash {
			invalid++
		}
	}
	tipHash := ""
	if len(receipts) > 0 {
		tipHash = receipts[0].ReceiptHash
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"valid":     invalid == 0,
		"checked":   len(receipts),
		"invalid":   invalid,
		"tipHash":   tipHash,
		"stateHash": l.backend.store.StateHashHex(),
		"revision":  l.backend.store.CurrentRevision(),
	})
}
