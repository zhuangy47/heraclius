package fault

import (
	"bytes"
	"testing"
	"time"

	"github.com/SmartBFT-Go/consensus/smartbftprotos"
)

func TestNilInjectorIsNoop(t *testing.T) {
	var i *Injector

	if i.ShouldDropNetwork("node-1", "BFTConsensus") {
		t.Fatal("nil injector must not drop")
	}
	if d := i.NetworkDelay("node-1", "BFTConsensus"); d != 0 {
		t.Fatalf("nil injector must not delay, got %v", d)
	}
	if n := i.ShouldDuplicate("node-1", "BFTConsensus"); n != 0 {
		t.Fatalf("nil injector must not duplicate, got %d", n)
	}
	in := []byte("hello")
	out := i.MaybeCorrupt("node-1", "BFTConsensus", in)
	if !bytes.Equal(in, out) {
		t.Fatalf("nil injector must not corrupt, got %x", out)
	}
	if got := i.TamperConsensus(1, &smartbftprotos.Message{}); got == nil {
		t.Fatal("nil injector must pass through consensus message")
	}
	sig := []byte{1, 2, 3, 4}
	if got := i.TamperSignature(sig); !bytes.Equal(sig, got) {
		t.Fatal("nil injector must not tamper signature")
	}
	d := [32]byte{1}
	if i.TamperDigest(d) != d {
		t.Fatal("nil injector must not tamper digest")
	}
}

func TestEmptyProfileReturnsNil(t *testing.T) {
	if NewInjector(nil) != nil {
		t.Fatal("nil profile -> nil injector")
	}
	if NewInjector(&Profile{}) != nil {
		t.Fatal("empty rules -> nil injector")
	}
}

func TestDropAlwaysFires(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultDrop, Probability: 1.0, MsgType: "BFTConsensus"},
		},
	})
	if !inj.ShouldDropNetwork("any", "BFTConsensus") {
		t.Fatal("p=1 should always drop")
	}
	if inj.ShouldDropNetwork("any", "ClientRequest") {
		t.Fatal("rule restricted to BFTConsensus should not match other types")
	}
}

func TestDropZeroProbNeverFires(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultDrop, Probability: 0.0, MsgType: "*"},
		},
	})
	for k := 0; k < 100; k++ {
		if inj.ShouldDropNetwork("any", "BFTConsensus") {
			t.Fatal("p=0 should never drop")
		}
	}
}

func TestDropDeterministicWithSeed(t *testing.T) {
	mk := func() *Injector {
		return NewInjector(&Profile{
			Seed: 42,
			Rules: []Rule{
				{Type: FaultDrop, Probability: 0.5, MsgType: "*"},
			},
		})
	}
	a, b := mk(), mk()
	for k := 0; k < 50; k++ {
		if a.ShouldDropNetwork("t", "BFTConsensus") != b.ShouldDropNetwork("t", "BFTConsensus") {
			t.Fatalf("same seed must produce same sequence at iter %d", k)
		}
	}
}

func TestTargetNodeFiltering(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultDrop, Probability: 1.0, TargetNode: "node-3"},
		},
	})
	if !inj.ShouldDropNetwork("node-3", "BFTConsensus") {
		t.Fatal("rule should match target node-3")
	}
	if inj.ShouldDropNetwork("node-1", "BFTConsensus") {
		t.Fatal("rule should not match other nodes")
	}
}

func TestNetworkDelayRange(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultDelay, Probability: 1.0, MsgType: "*", DelayMinMs: 50, DelayMaxMs: 100},
		},
	})
	for k := 0; k < 50; k++ {
		d := inj.NetworkDelay("t", "BFTConsensus")
		if d < 50*time.Millisecond || d > 100*time.Millisecond {
			t.Fatalf("delay out of range: %v", d)
		}
	}
}

func TestEquivocateProducesDivergentPayloads(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultEquivocate, Probability: 1.0, MsgType: "BFTConsensus", Phase: "PrePrepare"},
		},
	})
	mk := func() *smartbftprotos.Message {
		return &smartbftprotos.Message{
			Content: &smartbftprotos.Message_PrePrepare{
				PrePrepare: &smartbftprotos.PrePrepare{
					Proposal: &smartbftprotos.Proposal{Payload: []byte("original-payload")},
				},
			},
		}
	}

	out1 := inj.TamperConsensus(1, mk())
	out2 := inj.TamperConsensus(2, mk())
	if out1 == nil || out2 == nil {
		t.Fatal("equivocate should not drop")
	}
	p1 := out1.GetPrePrepare().Proposal.Payload
	p2 := out2.GetPrePrepare().Proposal.Payload
	if bytes.Equal(p1, p2) {
		t.Fatal("equivocate must produce different payloads per target")
	}
	if bytes.Equal(p1, []byte("original-payload")) {
		t.Fatal("equivocate must mutate payload for target 1")
	}

	out1again := inj.TamperConsensus(1, mk())
	if !bytes.Equal(out1again.GetPrePrepare().Proposal.Payload, p1) {
		t.Fatal("equivocate must be deterministic per target")
	}
}

func TestEquivocateOnNonPrePrepareIsNoop(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultEquivocate, Probability: 1.0, MsgType: "*"},
		},
	})
	m := &smartbftprotos.Message{
		Content: &smartbftprotos.Message_Prepare{
			Prepare: &smartbftprotos.Prepare{Seq: 5},
		},
	}
	out := inj.TamperConsensus(1, m)
	if out == nil {
		t.Fatal("equivocate on non-PrePrepare should not drop")
	}
	if out.GetPrepare().Seq != 5 {
		t.Fatal("Prepare should pass through unchanged")
	}
}

func TestSilentDropsAll(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultSilent, Probability: 1.0, MsgType: "*"},
		},
	})
	m := &smartbftprotos.Message{
		Content: &smartbftprotos.Message_PrePrepare{
			PrePrepare: &smartbftprotos.PrePrepare{
				Proposal: &smartbftprotos.Proposal{Payload: []byte("x")},
			},
		},
	}
	if inj.TamperConsensus(1, m) != nil {
		t.Fatal("silent should drop")
	}
}

func TestMutePhaseDropsOnlyMatchingPhase(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultMutePhase, Probability: 1.0, Phase: "Commit"},
		},
	})
	commit := &smartbftprotos.Message{
		Content: &smartbftprotos.Message_Commit{Commit: &smartbftprotos.Commit{}},
	}
	prep := &smartbftprotos.Message{
		Content: &smartbftprotos.Message_Prepare{Prepare: &smartbftprotos.Prepare{}},
	}
	if inj.TamperConsensus(1, commit) != nil {
		t.Fatal("mute_phase=Commit should drop commits")
	}
	if inj.TamperConsensus(1, prep) == nil {
		t.Fatal("mute_phase=Commit must not drop prepares")
	}
}

func TestBadSignatureMutates(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultBadSignature, Probability: 1.0},
		},
	})
	sig := []byte{1, 2, 3, 4, 5, 6, 7, 8}
	out := inj.TamperSignature(sig)
	if bytes.Equal(out, sig) {
		t.Fatal("bad_signature must mutate signature")
	}
	if len(out) != len(sig) {
		t.Fatal("signature length must be preserved")
	}
}

func TestWrongDigestMutates(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultWrongDigest, Probability: 1.0},
		},
	})
	d := [32]byte{}
	for k := range d {
		d[k] = byte(k)
	}
	out := inj.TamperDigest(d)
	if out == d {
		t.Fatal("wrong_digest must mutate digest")
	}
}

func TestCorruptFlipsBytes(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultCorrupt, Probability: 1.0, CorruptBytes: 2},
		},
	})
	in := bytes.Repeat([]byte{0xAA}, 32)
	out := inj.MaybeCorrupt("t", "BFTConsensus", in)
	if bytes.Equal(in, out) {
		t.Fatal("corrupt must produce a different payload")
	}
	if len(out) != len(in) {
		t.Fatal("corrupt must preserve length")
	}
}

func TestDuplicateExtraCount(t *testing.T) {
	inj := NewInjector(&Profile{
		Seed: 1,
		Rules: []Rule{
			{Type: FaultDuplicate, Probability: 1.0, MsgType: "*", ExtraCopies: 3},
		},
	})
	if n := inj.ShouldDuplicate("t", "BFTConsensus"); n != 3 {
		t.Fatalf("expected 3 extra copies, got %d", n)
	}
}
