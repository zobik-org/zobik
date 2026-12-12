package spawner_test

import (
	"context"
	"encoding/json"
	"log"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/role/spawner"
	"zobik.org/zobik/internal/testnet"
)

// fakeMonitor is a Network Monitor that answers the point form of node_query
// with the vectors the test sets, and rejects a node it has none for.
type fakeMonitor struct {
	mu      sync.Mutex
	vectors map[string]map[string]any
	// assignments is each node's topic_assignments, zero if absent.
	assignments map[string]int
}

func (m *fakeMonitor) set(node string, v map[string]any) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.vectors[node] = v
}

// assign sets the node's topic_assignments.
func (m *fakeMonitor) assign(node string, n int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.assignments[node] = n
}

// topicAssignments is the node's topic_assignments; zero without a fake.
func (m *fakeMonitor) topicAssignments(node string) int {
	if m == nil {
		return 0
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.assignments[node]
}

func (m *fakeMonitor) start(n *testnet.Net) {
	id := n.ID("network_monitor")
	announced := n.Tap(bus.SubjectAnnounced(spawner.TopicNodeQuery))
	assigned := n.Tap(bus.SubjectAddressed(bus.TypeAssigned, id))
	rejected := n.Tap(bus.SubjectAddressed(bus.TypeRejected, id))
	n.Start("network_monitor", func(ctx context.Context, rt *role.Runtime, nc *nats.Conn) error {
		js, err := jetstream.New(nc)
		if err != nil {
			return err
		}
		c := claim.New(rt.ID, rt.Credential, js, nc, spawner.TopicNodeQuery)
		rt.SetReady(true)
		read := func(msg *nats.Msg) *bus.Event {
			var e bus.Event
			if json.Unmarshal(msg.Data, &e) != nil {
				return nil
			}
			return &e
		}
		for {
			select {
			case <-ctx.Done():
				return nil
			case msg := <-announced:
				if e := read(msg); e != nil {
					if err := c.Propose(ctx, e, nil); err != nil {
						log.Printf("fake network_monitor: %v", err)
					}
				}
			case msg := <-rejected:
				if e := read(msg); e != nil {
					c.Rejected(e)
				}
			case msg := <-assigned:
				e := read(msg)
				if e == nil {
					continue
				}
				a, ok := c.Assigned(e)
				if !ok {
					continue
				}
				var req struct {
					NodeID      string `json:"node_id"`
					TargetTopic string `json:"target_topic"`
				}
				json.Unmarshal(a.Announcement.Data, &req)
				m.mu.Lock()
				v, ok := m.vectors[req.NodeID]
				assignments := m.assignments[req.NodeID]
				m.mu.Unlock()
				if !ok {
					err = c.Fail(ctx, a, "request_invalid", req.NodeID+" is not a node the Spawner provisioned")
				} else {
					err = c.Complete(ctx, a, map[string]any{"node_id": req.NodeID, "target_topic": req.TargetTopic, "signals": v, "topic_assignments": assignments})
				}
				if err != nil {
					log.Printf("fake network_monitor: %v", err)
				}
			}
		}
	})
}

// vector is a signal vector: n observations, the margin to the constraint,
// the own cost per task and per resolution, and the median duration.
func vector(n int, margin, cost, duration float64) map[string]any {
	return map[string]any{
		"n_observations": n, "notice_provenance": 0, "memory_kills": 0, "margin": margin,
		"cost_own_p50": cost, "cost_subtree_p50": 0, "cost_per_resolution_own": cost, "cost_per_resolution_subtree": 0,
		"duration_p50": duration,
	}
}

// immatureVector has fewer than min_observations: no signal of the quality
// and cost axes is defined.
func immatureVector(n int) map[string]any {
	return map[string]any{"n_observations": n, "notice_provenance": 0, "memory_kills": 0}
}

// The entries of the comparison tests, on the topic pick: under is the node
// under review; near is within agent_similarity_floor of it, far is not.
var (
	under   = "sha256:" + strings.Repeat("a1", 32)
	near    = "sha256:" + strings.Repeat("a2", 32)
	nearer  = "sha256:" + strings.Repeat("a3", 32)
	far     = "sha256:" + strings.Repeat("a4", 32)
	noSlope = []float32{0.99, 0, 0.14, 0}
)

type comparison struct {
	*fixture
	monitor *fakeMonitor
	closes  chan *nats.Msg
}

func newComparison(t *testing.T, edits ...func(globalconfig.Values)) *comparison {
	m := &fakeMonitor{vectors: map[string]map[string]any{}, assignments: map[string]int{}}
	f := newFixtureWith(t, time.Hour, false, m, append([]func(globalconfig.Values){fast}, edits...)...)
	f.failures = f.Tap(bus.TypeFailed + "." + requester + ".>")
	f.driver.vectors["under"], f.driver.vectors["near"], f.driver.vectors["nearer"], f.driver.vectors["far"] =
		taskVector, nearVector, noSlope, farVector
	f.entry("pick", under, "under", nil)
	f.entry("pick", near, "near", nil)
	f.entry("pick", nearer, "nearer", nil)
	f.entry("pick", far, "far", nil)
	return &comparison{fixture: f, monitor: m, closes: f.Tap("task.*." + requester + "." + spawner.TopicReview)}
}

// node puts a node of digest on pick with floor, measured by v.
func (c *comparison) node(id, digest string, floor float64, v map[string]any) {
	c.driver.mu.Lock()
	c.driver.fleet = append(c.driver.fleet, spawner.Running{NodeID: id, Topic: "pick", ArtifactRef: digest,
		ModelID: c.driver.modelID, SimilarityFloor: floor, MemoryMB: nodeMB, Provisioned: time.Now()})
	c.driver.mu.Unlock()
	if v != nil {
		c.monitor.set(id, v)
	}
}

// reviewed reviews UNDER for reason with its vector v and waits for the close.
func (c *comparison) reviewed(reason string, v map[string]any) (string, map[string]any) {
	c.T.Helper()
	c.monitor.set("UNDER", v)
	return c.await(c.closes, c.reviewWith("UNDER", "pick", reason, v), 30*time.Second)
}

func (c *comparison) running(id string) bool {
	fleet, _ := c.driver.Fleet(c.Ctx)
	for _, n := range fleet {
		if n.NodeID == id {
			return true
		}
	}
	return false
}

func (c *comparison) niche() (n struct {
	SuccessiveCandidates int `json:"successive_candidates"`
	SuccessiveReviews    int `json:"successive_reviews"`
}) {
	c.cat.Record(c.Ctx, network, "niche:pick", &n)
	return n
}

// Under disqualification, any healthy neighbor with a floor no higher than
// N's beats it: N is archived with its trigger_reason, and the niche's
// counters are cleared. One with a higher floor covers a subset and does not
// (architecture §3.13.4, §3.13.5).
func TestWinningNeighbor(t *testing.T) {
	c := newComparison(t)
	c.cat.PutRecord(c.Ctx, network, "niche:pick", map[string]any{"successive_candidates": 2, "successive_reviews": 3}, catalog.Write{})
	c.node("UNDER", under, 0.5, nil)
	c.node("UNARROW", near, 0.6, vector(10, 0.2, 9, 9000))
	bad := vector(10, -0.1, 0.1, 100)

	typ, data := c.reviewed("low_score", bad)
	if typ != bus.TypeCompleted || data["reason"] != spawner.ReasonNoCandidate || !c.running("UNDER") {
		t.Fatalf("a narrower neighbor: %s %v", typ, data)
	}

	c.node("UWIDE", nearer, 0.5, vector(10, 0.2, 9, 9000))
	typ, data = c.reviewed("low_score", bad)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("%s %v", typ, data)
	}
	if c.running("UNDER") || !c.running("UWIDE") || !c.running("UNARROW") {
		t.Errorf("the fleet: %+v", c.driver.fleet)
	}
	var row struct {
		TriggerReason string `json:"trigger_reason"`
	}
	if _, ok, _ := c.cat.Record(c.Ctx, network, "floor:"+under+":0.5", &row); !ok || row.TriggerReason != "low_score" {
		t.Errorf("floor row %v %+v", ok, row)
	}
	if n := c.niche(); n.SuccessiveCandidates != 0 || n.SuccessiveReviews != 0 {
		t.Errorf("the niche's counters: %+v", n)
	}
}

// A pair still maturing snoozes the review for node_review_snooze, whichever
// of the two is maturing; a neighbor that beats N archives it even with that
// trial open (architecture §3.13.4, §3.13.5).
func TestImmatureNeighbor(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("UCANDIDATE", near, 0.5, immatureVector(2))
	bad := vector(10, -0.1, 1, 100)

	typ, data := c.reviewed("low_score", bad)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed || data["snooze_until"] != float64(6) {
		t.Fatalf("immature: %s %v", typ, data)
	}
	c.node("UHEALTHY", nearer, 0.5, vector(10, 0.1, 1, 100))
	if typ, data := c.reviewed("low_score", immatureVector(3)); typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed {
		t.Fatalf("N maturing: %s %v", typ, data)
	}
	if typ, data := c.reviewed("low_score", bad); typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("with a winner: %s %v", typ, data)
	}
}

// Under tie-break, a difference within promotion_margin archives no one and
// closes no_action, whose snooze doubles no_action_snooze on each successive
// review up to max_exploration_backoff; a cheaper neighbor beyond the margin
// archives N (architecture §3.13.4, §3.13.5; implementation §4.2).
func TestTieBreak(t *testing.T) {
	c := newComparison(t, func(v globalconfig.Values) {
		testnet.Set(v, map[string]any{"no_action_snooze": 1000, "max_exploration_backoff": 3000})
	})
	c.node("UNDER", under, 0.5, nil)
	c.node("UNEAR", near, 0.5, vector(10, 0.1, 0.95, 100))
	healthy := vector(10, 0.2, 1, 100)

	for _, want := range []float64{1000, 2000, 3000, 3000} {
		typ, data := c.reviewed("routine", healthy)
		if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction || data["snooze_until"] != want || data["reason"] != nil {
			t.Fatalf("want %v: %s %v", want, typ, data)
		}
	}
	if n := c.niche(); n.SuccessiveReviews != 4 {
		t.Errorf("successive reviews %d", n.SuccessiveReviews)
	}

	// A review that comes back after its close failed is counted once.
	again := uuid.NewString()
	c.cat.PutRecord(c.Ctx, network, "niche:pick", map[string]any{"successive_reviews": 2, "counted_review": again}, catalog.Write{})
	typ, data := c.await(c.closes, c.reviewTask(again, "UNDER", "pick", "routine", healthy), 30*time.Second)
	if typ != bus.TypeCompleted || data["snooze_until"] != float64(2000) || c.niche().SuccessiveReviews != 2 {
		t.Fatalf("again: %s %v, %+v", typ, data, c.niche())
	}

	c.monitor.set("UNEAR", vector(10, 0.1, 0.5, 100))
	if typ, data := c.reviewed("high_cost", healthy); typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("cheaper: %s %v", typ, data)
	}
	if n := c.niche(); n.SuccessiveReviews != 0 {
		t.Errorf("archiving did not clear the successive reviews: %d", n.SuccessiveReviews)
	}
}

// A paid neighbor does not beat a node that spends nothing by being faster:
// the objective of the pair is cost (implementation §4.1).
func TestPairObjective(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("UPAID", near, 0.5, vector(10, 0.2, 0.02, 1000))
	typ, data := c.reviewed("high_latency", vector(10, 0.2, 0, 2000))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction {
		t.Fatalf("%s %v", typ, data)
	}
}

// Under tie-break, an N that is not evaluable closes no_action with
// not_evaluable; without a neighbor and without an archived entry that beats
// it, no_action with no_candidate; a neighbor whose signals cannot be read
// makes it abstain (architecture §3.13.4).
func TestTieBreakWithoutComparison(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("UFAR", far, 0.5, vector(10, 0.2, 0.1, 100))
	healthy := vector(10, 0.2, 1, 100)

	if typ, data := c.reviewed("routine", immatureVector(2)); typ != bus.TypeCompleted || data["reason"] != spawner.ReasonNotEvaluable {
		t.Errorf("not evaluable: %s %v", typ, data)
	}
	if typ, data := c.reviewed("routine", healthy); typ != bus.TypeCompleted || data["reason"] != spawner.ReasonNoCandidate {
		t.Errorf("no neighbor: %s %v", typ, data)
	}
	c.node("UUNREAD", near, 0.5, nil)
	typ, data := c.reviewed("routine", healthy)
	if reason, _ := data["failure_reason"].(string); typ != bus.TypeFailed || !strings.HasPrefix(reason, "abstaining:") {
		t.Errorf("unreadable neighbor: %s %v", typ, data)
	}
	if !c.running("UNDER") {
		t.Error("N was archived")
	}
}

// Among the entries that would have proposed, the vacancy prefers the one
// whose evidence beats the others, over a closer one; it leaves out one whose
// current snapshot violates the constraint, and one whose snapshot aged is not
// evaluable (architecture §3.13.2, implementation §4.3).
func TestVacancyEvidence(t *testing.T) {
	c := newComparison(t)
	cheap, dear, bad, old := "sha256:"+strings.Repeat("b1", 32), "sha256:"+strings.Repeat("b2", 32),
		"sha256:"+strings.Repeat("b3", 32), "sha256:"+strings.Repeat("b4", 32)
	c.driver.vectors["cheap"], c.driver.vectors["dear"], c.driver.vectors["bad"], c.driver.vectors["old"] =
		[]float32{0.6, 0.8, 0, 0}, farVector, nearVector, echoVector
	for _, e := range []struct {
		digest, text string
		snapshot     map[string]any
		at           time.Time
	}{
		{cheap, "cheap", vector(10, 0.1, 0.5, 100), time.Now()},
		{dear, "dear", vector(10, 0.1, 1, 100), time.Now()},
		{bad, "bad", vector(10, -0.1, 0.1, 100), time.Now()},
		{old, "old", vector(10, 0.1, 0.1, 100), time.Now().Add(-40 * 24 * time.Hour)},
	} {
		c.entry("vacant", e.digest, e.text, nil)
		c.cat.PutRecord(c.Ctx, network, "floor:"+e.digest+":0.5",
			map[string]any{"trigger_reason": "low_usage", "model_id": c.driver.modelID, "archived_at": e.at, "snapshot": e.snapshot}, catalog.Write{})
	}
	c.announce("vacant", c.driver.modelID)
	if !eventually(t, 15*time.Second, func() bool { return c.driver.actCount() >= 1 }) {
		t.Fatal("no node was provisioned")
	}
	if got := c.driver.acts[0].Entry.ArtifactRef; got != cheap {
		t.Errorf("provisioned %s, want %s", got, cheap)
	}
}
