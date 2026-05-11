package bft

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"testing"

	"github.com/SmartBFT-Go/consensus/pkg/types"
)

func TestSigner_SignAndVerify(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)

	signer := &Signer{NodeID: 1, PrivKey: priv}
	msg := []byte("test message")

	sig := signer.Sign(msg)
	if !ed25519.Verify(pub, msg, sig) {
		t.Fatal("signature should verify")
	}
}

func TestSigner_SignProposal(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	logic := &mockLogic{}

	signer := &Signer{NodeID: 42, PrivKey: priv, Logic: logic}
	proposal := types.Proposal{
		Header:               []byte("header"),
		Payload:              []byte("payload"),
		VerificationSequence: 1,
	}

	sig := signer.SignProposal(proposal, nil)
	if sig == nil {
		t.Fatal("signature should not be nil")
	}
	if sig.ID != 42 {
		t.Errorf("expected node ID 42, got %d", sig.ID)
	}

	digest := logic.ProposalDigest(proposal.Payload)
	if !ed25519.Verify(pub, digest[:], sig.Value) {
		t.Fatal("proposal signature should verify")
	}
}

func TestVerifier_VerifyConsenterSig(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	logic := &mockLogic{}

	signer := &Signer{NodeID: 1, PrivKey: priv, Logic: logic}
	verifier := &Verifier{
		Logic:      logic,
		PublicKeys: map[uint64]ed25519.PublicKey{1: pub},
	}

	proposal := types.Proposal{
		Header:               []byte("h"),
		Payload:              []byte("p"),
		VerificationSequence: 5,
	}

	sig := signer.SignProposal(proposal, nil)
	_, err := verifier.VerifyConsenterSig(*sig, proposal)
	if err != nil {
		t.Fatalf("verify consenter sig: %v", err)
	}
}

func TestVerifier_VerifyConsenterSig_UnknownNode(t *testing.T) {
	_, priv, _ := ed25519.GenerateKey(rand.Reader)
	logic := &mockLogic{}

	signer := &Signer{NodeID: 99, PrivKey: priv, Logic: logic}
	verifier := &Verifier{
		Logic:      logic,
		PublicKeys: map[uint64]ed25519.PublicKey{},
	}

	proposal := types.Proposal{Payload: []byte("p")}
	sig := signer.SignProposal(proposal, nil)

	_, err := verifier.VerifyConsenterSig(*sig, proposal)
	if err == nil {
		t.Fatal("should reject unknown node")
	}
}

func TestVerifier_VerifyConsenterSig_WrongPayload(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)
	logic := &mockLogic{}

	signer := &Signer{NodeID: 1, PrivKey: priv, Logic: logic}
	verifier := &Verifier{
		Logic:      logic,
		PublicKeys: map[uint64]ed25519.PublicKey{1: pub},
	}

	proposal1 := types.Proposal{Payload: []byte("original")}
	proposal2 := types.Proposal{Payload: []byte("different")}

	sig := signer.SignProposal(proposal1, nil)
	_, err := verifier.VerifyConsenterSig(*sig, proposal2)
	if err == nil {
		t.Fatal("should reject signature for wrong proposal")
	}
}

func TestVerifier_VerifySignature(t *testing.T) {
	pub, priv, _ := ed25519.GenerateKey(rand.Reader)

	verifier := &Verifier{
		PublicKeys: map[uint64]ed25519.PublicKey{1: pub},
	}

	// Msg is arbitrary-length payload (SmartBFT passes marshaled ViewData here).
	msg := []byte("marshaled-viewdata-bytes-of-arbitrary-length")

	sig := types.Signature{
		ID:    1,
		Value: ed25519.Sign(priv, msg),
		Msg:   msg,
	}

	if err := verifier.VerifySignature(sig); err != nil {
		t.Fatalf("verify signature: %v", err)
	}
}

func TestVerifier_VerifySignature_Invalid(t *testing.T) {
	pub, _, _ := ed25519.GenerateKey(rand.Reader)
	_, otherPriv, _ := ed25519.GenerateKey(rand.Reader)

	verifier := &Verifier{
		PublicKeys: map[uint64]ed25519.PublicKey{1: pub},
	}

	msg := []byte("marshaled-viewdata-bytes-of-arbitrary-length")

	sig := types.Signature{
		ID:    1,
		Value: ed25519.Sign(otherPriv, msg),
		Msg:   msg,
	}

	if err := verifier.VerifySignature(sig); err == nil {
		t.Fatal("should reject invalid signature")
	}
}

type mockLogic struct {
	assembleErr               error
	verifyErr                 error
	delivered                 [][]byte
	requestsFromPayloadResult []types.RequestInfo
}

func (m *mockLogic) AssemblePayload(requests [][]byte) ([]byte, error) {
	if m.assembleErr != nil {
		return nil, m.assembleErr
	}
	return json.Marshal(requests)
}

func (m *mockLogic) VerifyPayload(payload []byte) error {
	return m.verifyErr
}

func (m *mockLogic) Deliver(seqNum uint64, payload []byte, sigs []types.Signature) {
	m.delivered = append(m.delivered, payload)
}

func (m *mockLogic) InspectRequest(req []byte) (string, string) {
	return "client", string(req)
}

func (m *mockLogic) ProposalDigest(payload []byte) [32]byte {
	return sha256.Sum256(payload)
}

func (m *mockLogic) RequestsFromPayload(payload []byte) []types.RequestInfo {
	return m.requestsFromPayloadResult
}

func TestVerifier_VerifyProposal_Success(t *testing.T) {
	logic := &mockLogic{requestsFromPayloadResult: []types.RequestInfo{
		{ClientID: "client", ID: "req-1"},
		{ClientID: "client", ID: "req-2"},
	}}
	v := &Verifier{Logic: logic}

	infos, err := v.VerifyProposal(types.Proposal{Payload: []byte("anything")})
	if err != nil {
		t.Fatalf("verify proposal: %v", err)
	}
	if len(infos) != 2 {
		t.Fatalf("expected 2 request infos, got %d", len(infos))
	}
}

func TestVerifier_VerifyProposal_Failure(t *testing.T) {
	logic := &mockLogic{verifyErr: errTest}
	v := &Verifier{Logic: logic}

	proposal := types.Proposal{Payload: []byte("{}")}
	_, err := v.VerifyProposal(proposal)
	if err == nil {
		t.Fatal("should fail when VerifyPayload returns error")
	}
}

func TestVerifier_RequestsFromProposal(t *testing.T) {
	want := []types.RequestInfo{{ClientID: "coord-0", ID: "cd-5"}}
	logic := &mockLogic{requestsFromPayloadResult: want}
	v := &Verifier{Logic: logic}

	infos := v.RequestsFromProposal(types.Proposal{Payload: []byte("anything")})
	if len(infos) != 1 || infos[0] != want[0] {
		t.Fatalf("expected %v, got %v", want, infos)
	}
}

func TestRequestInspector(t *testing.T) {
	logic := &mockLogic{}
	ri := &RequestInspector{Logic: logic}

	info := ri.RequestID([]byte("test-req"))
	if info.ClientID != "client" {
		t.Errorf("expected client ID 'client', got %q", info.ClientID)
	}
	if info.ID != "test-req" {
		t.Errorf("expected ID 'test-req', got %q", info.ID)
	}
}

func TestWAL_Append(t *testing.T) {
	w := &WAL{}

	if err := w.Append([]byte("entry1"), false); err != nil {
		t.Fatal(err)
	}
	if err := w.Append([]byte("entry2"), false); err != nil {
		t.Fatal(err)
	}
	if len(w.entries) != 2 {
		t.Fatalf("expected 2 entries, got %d", len(w.entries))
	}
}

func TestWAL_AppendWithTruncate(t *testing.T) {
	w := &WAL{}
	w.Append([]byte("old"), false)
	w.Append([]byte("new"), true)

	if len(w.entries) != 1 {
		t.Fatalf("expected 1 entry after truncate, got %d", len(w.entries))
	}
	if string(w.entries[0]) != "new" {
		t.Errorf("expected 'new', got %q", w.entries[0])
	}
}

func TestSynchronizer_UpdateAndSync(t *testing.T) {
	s := &Synchronizer{}

	resp := s.Sync()
	if resp.Latest.Proposal.Payload != nil {
		t.Fatal("initial sync should have nil payload")
	}

	proposal := types.Proposal{Payload: []byte("decided")}
	sigs := []types.Signature{{ID: 1, Value: []byte("sig")}}
	s.UpdateLastDecision(proposal, sigs)

	resp = s.Sync()
	if string(resp.Latest.Proposal.Payload) != "decided" {
		t.Errorf("expected payload 'decided', got %q", resp.Latest.Proposal.Payload)
	}
	if len(resp.Latest.Signatures) != 1 {
		t.Errorf("expected 1 signature, got %d", len(resp.Latest.Signatures))
	}
}

func TestApplication_Deliver(t *testing.T) {
	logic := &mockLogic{}
	sync := &Synchronizer{}
	app := NewApplication(logic, []uint64{1, 2, 3, 4}, 1, sync)

	proposal := types.Proposal{Payload: []byte("payload-data")}
	sigs := []types.Signature{{ID: 1}}

	reconfig := app.Deliver(proposal, sigs)

	if len(logic.delivered) != 1 {
		t.Fatalf("expected 1 delivery, got %d", len(logic.delivered))
	}
	if string(logic.delivered[0]) != "payload-data" {
		t.Errorf("expected payload 'payload-data', got %q", logic.delivered[0])
	}

	if app.SeqNum.Load() != 1 {
		t.Errorf("expected seq 1, got %d", app.SeqNum.Load())
	}

	if reconfig.InLatestDecision {
		t.Error("should not indicate reconfig")
	}
	if len(reconfig.CurrentNodes) != 4 {
		t.Errorf("expected 4 current nodes, got %d", len(reconfig.CurrentNodes))
	}

	syncResp := sync.Sync()
	if string(syncResp.Latest.Proposal.Payload) != "payload-data" {
		t.Error("synchronizer should be updated")
	}
}

func TestApplication_DeliverMultiple(t *testing.T) {
	logic := &mockLogic{}
	sync := &Synchronizer{}
	app := NewApplication(logic, []uint64{1, 2, 3, 4}, 2, sync)

	app.Deliver(types.Proposal{Payload: []byte("first")}, nil)
	app.Deliver(types.Proposal{Payload: []byte("second")}, nil)

	if app.SeqNum.Load() != 2 {
		t.Errorf("expected seq 2, got %d", app.SeqNum.Load())
	}
	if len(logic.delivered) != 2 {
		t.Fatalf("expected 2 deliveries, got %d", len(logic.delivered))
	}
}

func TestAssembler_AssembleProposal(t *testing.T) {
	logic := &mockLogic{}
	v := &Verifier{}
	a := &Assembler{Logic: logic, Verifier: v}

	requests := [][]byte{[]byte("req1"), []byte("req2")}
	proposal := a.AssembleProposal([]byte("meta"), requests)

	if proposal.Payload == nil {
		t.Fatal("payload should not be nil")
	}
	if proposal.VerificationSequence != 0 {
		t.Errorf("expected verification sequence 0, got %d", proposal.VerificationSequence)
	}

	proposal2 := a.AssembleProposal(nil, nil)
	if proposal2.VerificationSequence != 0 {
		t.Errorf("expected verification sequence 0, got %d", proposal2.VerificationSequence)
	}
}

func TestAssembler_AssembleProposal_Error(t *testing.T) {
	logic := &mockLogic{assembleErr: errTest}
	a := &Assembler{Logic: logic, Verifier: &Verifier{}}

	proposal := a.AssembleProposal(nil, nil)
	if proposal.Payload == nil {
		t.Fatal("payload should contain error marker")
	}
}

var errTest = fmt.Errorf("test error")
