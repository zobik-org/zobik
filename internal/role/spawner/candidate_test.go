package spawner_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/egress"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/role/spawner"
	"zobik.org/zobik/internal/signing"
	"zobik.org/zobik/internal/testnet"
)

// archived writes a row of digest's floor history at floor, with snapshot
// written now: the entry runs nowhere and is measured with it.
func (c *comparison) archived(digest, floor string, snapshot map[string]any) {
	c.cat.PutRecord(c.Ctx, network, "floor:"+digest+":"+floor,
		map[string]any{"trigger_reason": "low_usage", "model_id": c.driver.modelID, "archived_at": time.Now(), "snapshot": snapshot}, catalog.Write{})
}

// reviewOf reviews node for reason with its vector v and waits for the close.
func (c *comparison) reviewOf(node, reason string, v map[string]any) (string, map[string]any) {
	c.T.Helper()
	c.monitor.set(node, v)
	return c.await(c.closes, c.reviewWith(node, "pick", reason, v), 30*time.Second)
}

func (c *comparison) floorRow(digest, floor string) (row struct {
	TriggerReason string `json:"trigger_reason"`
}, ok bool) {
	_, ok, _ = c.cat.Record(c.Ctx, network, "floor:"+digest+":"+floor, &row)
	return row, ok
}

// close is the entry within agent_similarity_floor of under that violates the
// constraint in the replacement test.
var closeDigest = "sha256:" + strings.Repeat("a5", 32)

// Under disqualification with no neighbor that beats N, the review revives as
// a replacement candidate the archived entry close to N whose current snapshot
// satisfies the constraint, with a floor no higher than N's: it marks the
// candidate, counts it toward max_successive_candidates and snoozes N. While
// the candidate matures, the next review of N snoozes it again (architecture
// §3.13.4, §3.13.5; implementation §1.2.4, §4.3).
func TestReplacementCandidate(t *testing.T) {
	c := newComparison(t)
	c.driver.vectors["close"] = []float32{0.995, 0.1, 0, 0}
	c.entry("pick", closeDigest, "close", nil)
	c.node("UNDER", under, 0.5, nil)
	c.archived(near, "0.5", vector(10, 0.1, 5, 100))
	c.archived(nearer, "0.6", vector(10, 0.2, 0.1, 100))       // a narrower floor covers a subset
	c.archived(far, "0.5", vector(10, 0.2, 0.1, 100))          // outside agent_similarity_floor
	c.archived(closeDigest, "0.5", vector(10, -0.1, 0.1, 100)) // violates the constraint
	bad := vector(10, -0.1, 1, 100)

	typ, data := c.reviewed("low_score", bad)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed || data["snooze_until"] != float64(6) {
		t.Fatalf("%s %v", typ, data)
	}
	if c.driver.actCount() != 1 || c.driver.acts[0].Entry.ArtifactRef != near {
		t.Fatalf("the acts %+v", c.driver.acts)
	}
	if !c.cat.has("candidate:UNODE1") {
		t.Error("the candidate is not marked")
	}
	if n := c.niche(); n.SuccessiveCandidates != 1 || n.SuccessiveReviews != 0 {
		t.Errorf("the niche's counters: %+v", n)
	}

	c.monitor.set("UNODE1", immatureVector(2))
	if typ, data := c.reviewed("low_score", bad); typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed {
		t.Fatalf("with the candidate maturing: %s %v", typ, data)
	}
	if c.driver.actCount() != 1 {
		t.Errorf("a second candidate was provisioned: %+v", c.driver.acts)
	}
}

// A replacement that would reach max_successive_candidates caps the niche and
// closes capped, without provisioning (architecture §3.13.5).
func TestReplacementCapped(t *testing.T) {
	c := newComparison(t)
	c.cat.PutRecord(c.Ctx, network, "niche:pick", map[string]any{"successive_candidates": 3}, catalog.Write{})
	c.node("UNDER", under, 0.5, nil)
	c.archived(near, "0.5", vector(10, 0.1, 5, 100))

	typ, data := c.reviewed("low_score", vector(10, -0.1, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionCapped || data["snooze_until"] != nil {
		t.Fatalf("%s %v", typ, data)
	}
	var n struct {
		Capped bool `json:"capped"`
	}
	c.cat.Record(c.Ctx, network, "niche:pick", &n)
	if !n.Capped || c.driver.actCount() != 0 {
		t.Errorf("capped %v, acts %d", n.Capped, c.driver.actCount())
	}
}

// Under tie-break with no neighbor, the review provisions as an exploration
// candidate the archived entry that beats N, which counts toward the backoff
// and not toward max_successive_candidates. While it matures it holds the
// partition's max_concurrent_exploration slot; past max_candidate_maturation
// assignments of its topic without min_observations, the next review that
// counts the candidates archives it with maturation_expired (architecture
// §3.13.4, §3.13.5; implementation §1.2.4).
func TestExplorationCandidate(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("UFAR", far, 0.5, nil)
	c.archived(nearer, "0.5", vector(10, 0.1, 0.5, 100))
	healthy := vector(10, 0.2, 1, 100)

	typ, data := c.reviewed("routine", healthy)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed {
		t.Fatalf("%s %v", typ, data)
	}
	if c.driver.actCount() != 1 || c.driver.acts[0].Entry.ArtifactRef != nearer || !c.cat.has("candidate:UNODE1") {
		t.Fatalf("the acts %+v", c.driver.acts)
	}
	if n := c.niche(); n.SuccessiveCandidates != 0 || n.SuccessiveReviews != 1 {
		t.Errorf("the niche's counters: %+v", n)
	}

	c.monitor.set("UNODE1", immatureVector(2))
	c.monitor.assign("UNODE1", 59)
	typ, data = c.reviewOf("UFAR", "routine", healthy)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction || data["reason"] != spawner.ReasonExplorationCap {
		t.Fatalf("at the cap: %s %v", typ, data)
	}

	c.monitor.assign("UNODE1", 60)
	typ, data = c.reviewOf("UFAR", "routine", healthy)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction || data["reason"] != spawner.ReasonNoCandidate {
		t.Fatalf("after the expiry: %s %v", typ, data)
	}
	if c.running("UNODE1") || c.cat.has("candidate:UNODE1") || !c.running("UNDER") {
		t.Errorf("the fleet %+v", c.driver.fleet)
	}
	if row, ok := c.floorRow(nearer, "0.5"); !ok || row.TriggerReason != spawner.TriggerMaturationExpired {
		t.Errorf("the candidate's row %v %+v", ok, row)
	}
}

// A neighbor below min_observations holds back N's review only within
// max_candidate_maturation assignments of its topic; past them it neither
// competes nor keeps a trial open, and N goes on to the candidates. A marked
// candidate with min_observations loses the mark (architecture §3.13.5;
// implementation §1.2.4).
func TestStalledNeighbor(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("USTALLED", near, 0.5, immatureVector(2))
	c.node("UMATURE", nearer, 0.6, vector(10, 0.2, 1, 100))
	c.cat.PutRecord(c.Ctx, network, "candidate:UMATURE", map[string]any{"topic": "pick"}, catalog.Write{})
	bad := vector(10, -0.1, 1, 100)

	c.monitor.assign("USTALLED", 59)
	if typ, data := c.reviewed("low_score", bad); typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed {
		t.Fatalf("within the deadline: %s %v", typ, data)
	}
	if c.cat.has("candidate:UMATURE") {
		t.Error("the mature candidate keeps its mark")
	}
	c.monitor.assign("USTALLED", 60)
	typ, data := c.reviewed("low_score", bad)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction || data["reason"] != spawner.ReasonNoCandidate {
		t.Fatalf("past the deadline: %s %v", typ, data)
	}
	if !c.running("USTALLED") || !c.running("UMATURE") {
		t.Errorf("the fleet %+v", c.driver.fleet)
	}
}

// A candidate that does not fit closes no_action without evicting anyone, and
// a node with a slot only the operator associates receives no candidate
// (architecture §3.13.4, §3.13.10).
func TestCandidateNotProvisioned(t *testing.T) {
	paid := map[string]any{}
	json.Unmarshal(egress.EmbeddingsEntry("http://paid.test"), &paid)
	paid["grant_scope"] = egress.ScopeProvision
	c := newComparison(t, func(v globalconfig.Values) {
		testnet.Set(v, map[string]any{"egress_registry": map[string]any{
			"embeddings": egress.EmbeddingsEntry("http://embeddings.test"), "paid": paid,
		}})
	})
	c.node("UNDER", under, 0.5, nil)
	c.archived(near, "0.5", vector(10, 0.1, 5, 100))
	bad := vector(10, -0.1, 1, 100)

	c.driver.mu.Lock()
	c.driver.capacityMB = nodeMB + 1
	c.driver.mu.Unlock()
	typ, data := c.reviewed("low_score", bad)
	if typ != bus.TypeCompleted || data["reason"] != spawner.ReasonCapacityExhausted || !c.running("UNDER") || c.driver.actCount() != 0 {
		t.Fatalf("without room: %s %v, acts %d", typ, data, c.driver.actCount())
	}

	c.driver.mu.Lock()
	c.driver.capacityMB = 0
	c.driver.fleet[0].EgressGrants = []signing.Grant{{Slot: "pay", Entry: "paid"}}
	c.driver.mu.Unlock()
	if typ, data := c.reviewed("low_score", bad); typ != bus.TypeCompleted || data["reason"] != spawner.ReasonOperatorSlot || c.driver.actCount() != 0 {
		t.Fatalf("operator slot: %s %v", typ, data)
	}
}
