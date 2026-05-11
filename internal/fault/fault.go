// Byzantine fault injection. Nil Injector is a no-op
package fault

import (
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"time"

	"github.com/SmartBFT-Go/consensus/smartbftprotos"
	"github.com/golang/protobuf/proto"
)

type FaultType string

const (
	FaultDrop         FaultType = "drop"
	FaultDelay        FaultType = "delay"
	FaultDuplicate    FaultType = "duplicate"
	FaultCorrupt      FaultType = "corrupt"
	FaultEquivocate   FaultType = "equivocate"
	FaultBadSignature FaultType = "bad_signature"
	FaultWrongDigest  FaultType = "wrong_digest"
	FaultSilent       FaultType = "silent"
	FaultMutePhase    FaultType = "mute_phase"
)

// Rule matches by msg/phase/target ("" or "*" = any). First matching rule wins
type Rule struct {
	Type        FaultType `json:"type"`
	Probability float64   `json:"probability"`

	MsgType    string `json:"msg_type,omitempty"`
	Phase      string `json:"phase,omitempty"`
	TargetNode string `json:"target_node,omitempty"` // "node-%d" for BFT, raw addr for network

	DelayMinMs int `json:"delay_min_ms,omitempty"`
	DelayMaxMs int `json:"delay_max_ms,omitempty"`

	ExtraCopies int `json:"extra_copies,omitempty"`

	CorruptBytes int `json:"corrupt_bytes,omitempty"`
}

type Profile struct {
	Seed  int64  `json:"seed,omitempty"` // 0 -> time-seeded
	Rules []Rule `json:"rules"`
}

type Injector struct {
	mu    sync.Mutex
	rng   *rand.Rand
	rules []Rule
}

// NewInjector returns nil for nil/empty profile so callers keep the nil fast path
func NewInjector(p *Profile) *Injector {
	if p == nil || len(p.Rules) == 0 {
		return nil
	}
	seed := p.Seed
	if seed == 0 {
		seed = time.Now().UnixNano()
	}
	return &Injector{
		rng:   rand.New(rand.NewSource(seed)),
		rules: append([]Rule(nil), p.Rules...),
	}
}

func (i *Injector) roll() float64 {
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.rng.Float64()
}

func (i *Injector) rngIntn(n int) int {
	if n <= 0 {
		return 0
	}
	i.mu.Lock()
	defer i.mu.Unlock()
	return i.rng.Intn(n)
}

func (r *Rule) match(faultType FaultType, msgType, phase, target string) bool {
	if r.Type != faultType {
		return false
	}
	if !matchField(r.MsgType, msgType) {
		return false
	}
	if !matchField(r.Phase, phase) {
		return false
	}
	if !matchField(r.TargetNode, target) {
		return false
	}
	return true
}

func matchField(rule, value string) bool {
	if rule == "" || rule == "*" {
		return true
	}
	return rule == value
}

// firstMatch finds the first rule of type t, rolls its probability, and returns it on fire
// first syntactic match wins regardless of roll
func (i *Injector) firstMatch(t FaultType, msgType, phase, target string) *Rule {
	if i == nil {
		return nil
	}
	for idx := range i.rules {
		r := &i.rules[idx]
		if !r.match(t, msgType, phase, target) {
			continue
		}
		if i.roll() < r.Probability {
			return r
		}
		return nil
	}
	return nil
}

func (i *Injector) ShouldDropNetwork(target, msgType string) bool {
	if i == nil {
		return false
	}
	return i.firstMatch(FaultDrop, msgType, "", target) != nil
}

func (i *Injector) NetworkDelay(target, msgType string) time.Duration {
	if i == nil {
		return 0
	}
	r := i.firstMatch(FaultDelay, msgType, "", target)
	if r == nil {
		return 0
	}
	min := r.DelayMinMs
	max := r.DelayMaxMs
	if max < min {
		max = min
	}
	span := max - min
	add := 0
	if span > 0 {
		add = i.rngIntn(span + 1)
	}
	return time.Duration(min+add) * time.Millisecond
}

func (i *Injector) ShouldDuplicate(target, msgType string) int {
	if i == nil {
		return 0
	}
	r := i.firstMatch(FaultDuplicate, msgType, "", target)
	if r == nil {
		return 0
	}
	if r.ExtraCopies <= 0 {
		return 1
	}
	return r.ExtraCopies
}

func (i *Injector) MaybeCorrupt(target, msgType string, payload []byte) []byte {
	if i == nil || len(payload) == 0 {
		return payload
	}
	r := i.firstMatch(FaultCorrupt, msgType, "", target)
	if r == nil {
		return payload
	}
	out := make([]byte, len(payload))
	copy(out, payload)
	n := r.CorruptBytes
	if n <= 0 {
		n = 1
	}
	for k := 0; k < n; k++ {
		idx := i.rngIntn(len(out))
		out[idx] ^= 0xFF
	}
	return out
}

// TamperConsensus returns the message, mutated or nil-to-drop
// equivocate clones and mutates proposal payload deterministically per target so digests diverge
func (i *Injector) TamperConsensus(targetID uint64, m *smartbftprotos.Message) *smartbftprotos.Message {
	if i == nil || m == nil {
		return m
	}

	target := fmt.Sprintf("node-%d", targetID)
	phase := messagePhase(m)

	if i.firstMatch(FaultSilent, "BFTConsensus", phase, target) != nil {
		return nil
	}

	if i.firstMatch(FaultMutePhase, "BFTConsensus", phase, target) != nil {
		return nil
	}

	// equivocate is meaningful only for PrePrepare (carries proposal payload)
	if r := i.firstMatch(FaultEquivocate, "BFTConsensus", phase, target); r != nil {
		if pp := m.GetPrePrepare(); pp != nil && pp.Proposal != nil && len(pp.Proposal.Payload) > 0 {
			cloned := proto.Clone(m).(*smartbftprotos.Message)
			cloned.GetPrePrepare().Proposal.Payload = perTargetTamper(targetID, pp.Proposal.Payload)
			return cloned
		}
	}

	return m
}

func (i *Injector) TamperSignature(sig []byte) []byte {
	if i == nil || len(sig) == 0 {
		return sig
	}
	if i.firstMatch(FaultBadSignature, "BFTConsensus", "", "") == nil {
		return sig
	}
	out := make([]byte, len(sig))
	copy(out, sig)
	out[i.rngIntn(len(out))] ^= 0xFF
	return out
}

func (i *Injector) TamperDigest(d [32]byte) [32]byte {
	if i == nil {
		return d
	}
	if i.firstMatch(FaultWrongDigest, "BFTConsensus", "", "") == nil {
		return d
	}
	out := d
	out[i.rngIntn(32)] ^= 0xFF
	return out
}

func messagePhase(m *smartbftprotos.Message) string {
	switch {
	case m.GetPrePrepare() != nil:
		return "PrePrepare"
	case m.GetPrepare() != nil:
		return "Prepare"
	case m.GetCommit() != nil:
		return "Commit"
	case m.GetViewChange() != nil:
		return "ViewChange"
	case m.GetViewData() != nil:
		return "ViewData"
	case m.GetNewView() != nil:
		return "NewView"
	case m.GetHeartBeat() != nil:
		return "HeartBeat"
	case m.GetHeartBeatResponse() != nil:
		return "HeartBeatResponse"
	}
	return "Unknown"
}

// perTargetTamper appends an H(target||payload) suffix so each follower sees a distinct payload
func perTargetTamper(targetID uint64, payload []byte) []byte {
	var buf [8]byte
	binary.BigEndian.PutUint64(buf[:], targetID)
	h := sha256.New()
	h.Write(buf[:])
	h.Write(payload)
	suffix := h.Sum(nil)[:4]

	out := make([]byte, 0, len(payload)+len(suffix))
	out = append(out, payload...)
	out = append(out, suffix...)
	return out
}

func (r Rule) String() string {
	parts := []string{string(r.Type), fmt.Sprintf("p=%.2f", r.Probability)}
	if r.MsgType != "" {
		parts = append(parts, "msg="+r.MsgType)
	}
	if r.Phase != "" {
		parts = append(parts, "phase="+r.Phase)
	}
	if r.TargetNode != "" {
		parts = append(parts, "target="+r.TargetNode)
	}
	return strings.Join(parts, " ")
}
