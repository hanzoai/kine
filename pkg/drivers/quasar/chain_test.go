package quasar

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"
)

func TestQuasarBlockchainKineCloudOpsAndAIMiningReceipts(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	aA := freeLocalAddr(t)
	aB := freeLocalAddr(t)
	aC := freeLocalAddr(t)
	peers := []PeerInfo{
		{ID: "node-a", Addr: aA},
		{ID: "node-b", Addr: aB},
		{ID: "node-c", Addr: aC},
	}
	mkNode := func(id, addr string) *Backend {
		b, err := Open(ctx, &Config{
			DataDir:           t.TempDir(),
			NodeID:            id,
			ListenAddr:        addr,
			AdvertiseAddr:     addr,
			Peers:             peers,
			Quorum:            2,
			HeartbeatInterval: 100 * time.Millisecond,
			LeaseTimeout:      2 * time.Second,
			RPCTimeout:        3 * time.Second,
			SyncWrites:        false,
		})
		noErr(t, err)
		return b
	}

	nA := mkNode("node-a", aA)
	defer nA.Close()
	nB := mkNode("node-b", aB)
	defer nB.Close()
	nC := mkNode("node-c", aC)
	defer nC.Close()

	noErr(t, nA.Start(ctx))
	noErr(t, nB.Start(ctx))
	noErr(t, nC.Start(ctx))

	// 1. Submit a Cloud Operation via follower node-b HTTP handler.
	opBody, _ := json.Marshal(CloudChainOpIn{
		Kind:      "cloud.op",
		Org:       "zooqueen",
		Actor:     "zooqueen/antje",
		Action:    "POST /v1/projects/sites/deploy",
		Method:    "POST",
		Path:      "/v1/projects/sites/deploy",
		Status:    200,
		RequestID: "req-deploy-1",
	})
	rec1 := httptest.NewRecorder()
	nB.chain.handleOps(rec1, httptest.NewRequest(http.MethodPost, "/chain/ops", bytes.NewReader(opBody)))
	if rec1.Code != http.StatusOK {
		t.Fatalf("POST /chain/ops cloud.op status=%d body=%s", rec1.Code, rec1.Body.String())
	}
	var r1 CloudChainReceipt
	noErr(t, json.Unmarshal(rec1.Body.Bytes(), &r1))
	if r1.Beneficiary != DefaultBeneficiary || r1.ReceiptHash == "" || r1.StateHash == "" {
		t.Fatalf("unexpected cloud.op receipt: %+v", r1)
	}

	// 2. Submit a Hanzo Corp AI Mining Proof Receipt via node-c.
	aiBody, _ := json.Marshal(CloudChainOpIn{
		Kind:             "ai.mining_proof",
		Org:              "hanzo",
		Actor:            "hanzo/a",
		Model:            "enso-pro",
		Provider:         "hanzo-cloud",
		PromptTokens:     1200,
		CompletionTokens: 450,
		USD:              "0.0042",
		UsageRef:         "ai-ref-1",
		RequestID:        "req-ai-1",
	})
	rec2 := httptest.NewRecorder()
	nC.chain.handleOps(rec2, httptest.NewRequest(http.MethodPost, "/chain/ops", bytes.NewReader(aiBody)))
	if rec2.Code != http.StatusOK {
		t.Fatalf("POST /chain/ops ai.mining_proof status=%d body=%s", rec2.Code, rec2.Body.String())
	}
	var r2 CloudChainReceipt
	noErr(t, json.Unmarshal(rec2.Body.Bytes(), &r2))
	if r2.Beneficiary != DefaultBeneficiary || r2.ComputeUnits != 1650 || r2.KineRevision <= r1.KineRevision {
		t.Fatalf("unexpected ai.mining_proof receipt: %+v", r2)
	}

	// 3. Read GET /chain/head and GET /chain/verify from node-a (writer) — full cluster visibility.
	headRec := httptest.NewRecorder()
	nA.chain.handleHead(headRec, httptest.NewRequest(http.MethodGet, "/chain/head", nil))
	var head ChainHeadView
	noErr(t, json.Unmarshal(headRec.Body.Bytes(), &head))
	if head.Beneficiary != DefaultBeneficiary || head.AIProofCount != 1 || head.CloudOpCount != 1 || head.TotalComputeUnits != 1650 {
		t.Fatalf("unexpected /chain/head: %+v", head)
	}

	verifyRec := httptest.NewRecorder()
	nA.chain.handleVerify(verifyRec, httptest.NewRequest(http.MethodGet, "/chain/verify", nil))
	var v map[string]any
	noErr(t, json.Unmarshal(verifyRec.Body.Bytes(), &v))
	if v["valid"] != true || int(v["checked"].(float64)) != 2 {
		t.Fatalf("unexpected /chain/verify: %+v", v)
	}
}
