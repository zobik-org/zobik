package spawner_test

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"maps"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/egress"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/role/spawner"
	"zobik.org/zobik/internal/signing"
	"zobik.org/zobik/internal/testnet"
)

const operatorTopic = "hitl_contact_operator"

// growthKey is the reservation-raise key as the tests read it.
type growthKey struct {
	MemoryRequired int64          `json:"memory_required"`
	TaskID         string         `json:"task_id"`
	Decision       string         `json:"decision"`
	Question       map[string]any `json:"question"`
}

// growth is a comparison whose fleet makes under's raise a question: 512 + 32
// is above a quarter of 1700 and fits in it.
type growth struct {
	*comparison
	// asked are the announcements on hitl_contact_operator.
	asked chan *nats.Msg
}

func newGrowth(t *testing.T, edits ...func(globalconfig.Values)) *growth {
	c := newComparison(t, edits...)
	c.capacity(1700)
	return &growth{comparison: c, asked: c.Tap(bus.SubjectAnnounced(operatorTopic))}
}

func (g *growth) key() (k growthKey, ok bool) {
	_, ok, _ = g.cat.Record(g.Ctx, network, "memory_growth:"+under, &k)
	return k, ok
}

// attempt waits for the next attempt the Spawner announces.
func (g *growth) attempt() (*bus.Event, map[string]any) {
	g.T.Helper()
	timeout := time.After(15 * time.Second)
	for {
		select {
		case m := <-g.asked:
			var e bus.Event
			json.Unmarshal(m.Data, &e)
			if e.Source != g.ID("spawner") {
				continue // a re-announcement of the Task Broker's
			}
			var d map[string]any
			json.Unmarshal(e.Data, &d)
			return &e, d
		case <-timeout:
			g.T.Fatal("no query was announced")
		}
	}
}

// death reviews UNDER for a death by memory.
func (g *growth) death() map[string]any {
	g.T.Helper()
	v := vector(10, 0.2, 1, 100)
	v["memory_kills"], v["usage_share"] = 2, 0.75
	typ, data := g.reviewed("memory_exhausted", v)
	if typ != bus.TypeCompleted {
		g.T.Fatalf("%s %v", typ, data)
	}
	return data
}

// asks reviews a death that has to ask.
func (g *growth) asks() {
	g.T.Helper()
	if data := g.death(); data["action"] != spawner.ActionNoAction || data["reason"] != spawner.ReasonMemoryGrowth {
		g.T.Fatalf("the review closed %v", data)
	}
}

// operator is the Operator Channel: it takes every query it can and closes it
// with the next decision sent.
func (g *growth) operator() chan<- string {
	n := g.Net
	decisions := make(chan string, 1)
	id := n.ID("channel_operator")
	announced := n.Tap(bus.SubjectAnnounced(operatorTopic))
	assigned := n.Tap(bus.SubjectAddressed(bus.TypeAssigned, id))
	n.Start("channel_operator", func(ctx context.Context, rt *role.Runtime, nc *nats.Conn) error {
		js, err := jetstream.New(nc)
		if err != nil {
			return err
		}
		c := claim.New(rt.ID, rt.Credential, js, nc, operatorTopic)
		rt.SetReady(true)
		var held *claim.Assignment
		stop := func() {}
		defer func() { stop() }()
		for {
			var ready <-chan string
			if held != nil {
				ready = decisions
			}
			select {
			case <-ctx.Done():
				return nil
			case msg := <-announced:
				var e bus.Event
				json.Unmarshal(msg.Data, &e)
				if r := claim.ReadRound(&e); r.Attempts() == 1 || r.FinalRound {
					err = c.Propose(ctx, &e, nil)
				}
			case msg := <-assigned:
				var e bus.Event
				json.Unmarshal(msg.Data, &e)
				if a, ok := c.Assigned(&e); ok {
					stop()
					held, stop = a, c.KeepLease(a, func() time.Duration { return time.Second })
				}
			case d := <-ready:
				err = c.Complete(ctx, held, map[string]any{"decision": d})
				stop()
				held, stop = nil, func() {}
			}
			if err != nil {
				log.Printf("fake channel_operator: %v", err)
			}
		}
	})
	return decisions
}

// Above memory_auto_share of the capacity the Spawner asks the operator once,
// and N keeps running meanwhile, across a restart of the Spawner too. raise
// raises the entry's effective reservation, replaces N and clears the key
// (architecture §3.13.10, §3.15.7).
func TestMemoryGrowthRaise(t *testing.T) {
	g := newGrowth(t)
	decisions := g.operator()
	roots := g.Tap(bus.SubjectTerminal(bus.TypeCompleted, g.ID("spawner"), operatorTopic))
	g.node("UNDER", under, 0.5, nil)
	g.asks()

	e, d := g.attempt()
	details, _ := d["details"].(map[string]any)
	evidence, _ := d["evidence"].(map[string]any)
	if d["kind"] != "memory_growth" || d["scope"] != "entry" || d["outcome_if_silent"] != "remove" ||
		details["node_id"] != "UNDER" || details["memory_required"] != 256.0 || details["memory_requested"] != 512.0 ||
		details["fleet_capacity"] != 1700.0 || details["memory_auto_share"] != 0.25 || details["operator_slot"] != false ||
		evidence["memory_kills"] != 2.0 || evidence["usage_share"] != 0.75 {
		t.Errorf("the query %v", d)
	}
	if n := g.notice("memory_growth", "memory_growth:"+under); n["task_id"] != e.Subject {
		t.Errorf("the notice %v", n)
	}
	if !eventually(t, 10*time.Second, func() bool { k, _ := g.key(); return k.Question["assignee"] != nil }) {
		t.Fatal("the award was not kept")
	}

	g.restart()
	g.asks()
	if k, _ := g.key(); k.TaskID != e.Subject || k.MemoryRequired != 512 || g.driver.actCount() != 0 || !g.running("UNDER") || g.reservation() != 0 {
		t.Fatalf("while it asks: %+v, acts %d, the reservation %d", k, g.driver.actCount(), g.reservation())
	}

	decisions <- "raise"
	if !eventually(t, 15*time.Second, func() bool { _, ok := g.key(); return !ok }) {
		t.Fatal("the key was not cleared")
	}
	if g.running("UNDER") || !g.running("UNODE1") || g.driver.acts[0].MemoryMB != 512 || g.reservation() != 512 {
		t.Errorf("the fleet %+v, the reservation %d", g.driver.fleet, g.reservation())
	}
	if row, ok := g.floorRow(under, "0.5"); !ok || row.TriggerReason != "memory_exhausted" {
		t.Errorf("N's row %v %+v", ok, row)
	}
	// The question's root closes too.
	closed := map[string]bool{}
	for len(closed) < 2 {
		select {
		case m := <-roots:
			var c bus.Event
			json.Unmarshal(m.Data, &c)
			closed[c.Subject] = true
		case <-time.After(5 * time.Second):
			t.Fatalf("the root did not close: %v", closed)
		}
	}
	if len(g.notices) != 0 {
		t.Error("another notice")
	}
}

// remove archives N and stamps the key: another instance's death archives it
// without asking, and only the operator's node_provision brings the entry back
// and clears the key (architecture §3.13.2, §3.13.10).
func TestMemoryGrowthRemove(t *testing.T) {
	g := newGrowth(t)
	decisions := g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	g.attempt()
	decisions <- "remove"
	if !eventually(t, 15*time.Second, func() bool { k, _ := g.key(); return k.Decision == "remove" && k.Question == nil }) {
		t.Fatal("remove was not applied")
	}
	if row, ok := g.floorRow(under, "0.5"); g.running("UNDER") || !ok || row.TriggerReason != "memory_exceeded" || g.reservation() != 512 {
		t.Errorf("N's row %v %+v, the reservation %d", ok, row, g.reservation())
	}

	g.node("UNDER", under, 0.5, nil)
	if data := g.death(); data["action"] != spawner.ActionArchived || g.driver.actCount() != 0 || g.running("UNDER") {
		t.Errorf("another instance: %v, acts %d", data, g.driver.actCount())
	}
	if k, _ := g.key(); k.Decision != "remove" {
		t.Errorf("the key %+v", k)
	}

	if typ, data := g.outcome(g.send(request{targetTopic: "pick", artifactRef: under})); typ != bus.TypeCompleted {
		t.Fatalf("%s %v", typ, data)
	}
	if _, ok := g.key(); ok || g.driver.acts[0].MemoryMB != 512 {
		t.Errorf("after node_provision: key %v, acts %+v", ok, g.driver.acts)
	}
}

// An N that left before the answer has nothing to archive; the stamped key
// alone keeps the entry out of vacancy (architecture §3.13.2, §3.13.10).
func TestMemoryGrowthRemoveGone(t *testing.T) {
	g := newGrowth(t)
	decisions := g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	g.attempt()
	g.driver.mu.Lock()
	g.driver.fleet = nil
	g.driver.mu.Unlock()
	decisions <- "remove"
	if !eventually(t, 15*time.Second, func() bool { k, _ := g.key(); return k.Decision == "remove" && k.Question == nil }) {
		t.Fatal("remove was not applied")
	}
	g.announce("pick", g.driver.modelID)
	if !eventually(t, 15*time.Second, func() bool { return g.driver.actCount() > 0 }) {
		t.Fatal("the vacancy provisioned nothing")
	}
	if got := g.driver.acts[0].Entry.ArtifactRef; got == under {
		t.Error("the vacancy brought back the removed entry")
	}
}

// With nobody to answer, the rounds go vacant and the silence is remove, which
// a notice broadcasts (architecture §3.5.2, §3.15.7).
func TestMemoryGrowthSilence(t *testing.T) {
	g := newGrowth(t)
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	prev := ""
	for i, final := range []any{nil, nil, true} {
		e, d := g.attempt()
		if d["current_attempts"] != float64(i+1) || d["final_round"] != final || (i > 0 && d["previous_attempt"] != prev) {
			t.Fatalf("attempt %d: %v", i+1, d)
		}
		prev = e.Subject
	}
	if !eventually(t, 15*time.Second, func() bool { return !g.running("UNDER") }) {
		t.Fatal("N was not removed")
	}
	g.notice("memory_growth", "memory_growth:"+under)
	// The operator's audience has no channel either, and each says its own.
	kinds := map[string]any{}
	for range 2 {
		select {
		case m := <-g.notices:
			var e bus.Event
			json.Unmarshal(m.Data, &e)
			var d struct {
				Kind    string         `json:"kind"`
				Details map[string]any `json:"details"`
			}
			json.Unmarshal(e.Data, &d)
			kinds[d.Kind] = d.Details["outcome"]
		case <-time.After(5 * time.Second):
			t.Fatalf("the notices %v", kinds)
		}
	}
	if _, ok := kinds["audience_unreachable"]; !ok || kinds["memory_growth"] != "remove" {
		t.Errorf("the notices %v", kinds)
	}
}

// A close from an identity that holds no award of the attempt is discarded
// (implementation §6, The root and the split Operator Channel).
func TestMemoryGrowthForged(t *testing.T) {
	g := newGrowth(t)
	g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	e, _ := g.attempt()
	if !eventually(t, 10*time.Second, func() bool { k, _ := g.key(); return k.Question["assignee"] != nil }) {
		t.Fatal("the award was not kept")
	}
	forged, err := bus.NewEvent(bus.TypeCompleted, "UOTHER", e.Subject, map[string]any{
		"topic": operatorTopic, "decision": "remove", "metrics": map[string]any{"tokens_in": 0, "tokens_out": 0, "cost": 0, "duration_ms": 0},
	})
	if err != nil {
		t.Fatal(err)
	}
	forged.TraceParent, forged.ConfigVersion = e.TraceParent, e.ConfigVersion
	if err := bus.Publish(g.Ctx, g.JetStream(g.Conn(bus.PublishScope.Role, nil)), bus.SubjectTerminal(bus.TypeCompleted, g.ID("spawner"), operatorTopic), forged); err != nil {
		t.Fatal(err)
	}
	time.Sleep(1500 * time.Millisecond)
	if k, _ := g.key(); k.Decision != "" || !g.running("UNDER") {
		t.Fatalf("the forged close was applied: %+v", k)
	}
}

// An attempt whose close never comes is asked again after twice
// hitl_response_window (implementation §1.2.4).
func TestMemoryGrowthLostClose(t *testing.T) {
	g := newGrowth(t, func(v globalconfig.Values) { testnet.Set(v, map[string]any{"hitl_response_window": 1000}) })
	g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	first, _ := g.attempt()
	if _, d := g.attempt(); d["previous_attempt"] != first.Subject || d["current_attempts"] != 2.0 {
		t.Errorf("the second attempt %v", d)
	}
}

// The time of a lost close counts at the earliest from the Spawner's start,
// with the window the question's trace pinned: an old attempt still takes its
// answer after a restart and after the window is edited (implementation §1.2.4).
func TestMemoryGrowthLateAnswer(t *testing.T) {
	g := newGrowth(t)
	decisions := g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	first, _ := g.attempt()
	if !eventually(t, 10*time.Second, func() bool { k, _ := g.key(); return k.Question["assignee"] != nil }) {
		t.Fatal("the award was not kept")
	}

	js := g.Console
	head, rev, err := globalconfig.Head(g.Ctx, js)
	if err != nil {
		t.Fatal(err)
	}
	next, err := globalconfig.NextVersion(head.ConfigVersion)
	if err != nil {
		t.Fatal(err)
	}
	values := maps.Clone(head.Values)
	values["hitl_response_window"] = json.RawMessage("1000")
	if err := globalconfig.Publish(g.Ctx, js, rev, globalconfig.Record{
		ConfigVersion: next, PublishedAt: time.Now().UTC(), AuthorizedBy: globalconfig.AuthorizedByOperator, Values: values,
	}); err != nil {
		t.Fatal(err)
	}
	var raw map[string]any
	g.cat.Record(g.Ctx, network, "memory_growth:"+under, &raw)
	raw["question"].(map[string]any)["opened_at"] = time.Now().Add(-72 * time.Hour)
	g.cat.PutRecord(g.Ctx, network, "memory_growth:"+under, raw, catalog.Write{})
	g.restart()

	time.Sleep(8 * time.Second) // twice the edited window and a cycle of the loop
	if k, _ := g.key(); k.TaskID != first.Subject {
		t.Fatalf("it was asked again: %+v", k)
	}
	decisions <- "raise"
	if !eventually(t, 15*time.Second, func() bool { _, ok := g.key(); return !ok }) || g.running("UNDER") {
		t.Error("the answer was not applied")
	}
}

// The time of an attempt counts from its announcement, not from the write of
// its key (implementation §1.2.4).
func TestMemoryGrowthLateAnnouncement(t *testing.T) {
	g := newGrowth(t)
	g.operator()
	g.node("UNDER", under, 0.5, nil)
	old := time.Now().Add(-72 * time.Hour).UTC()
	g.cat.PutRecord(g.Ctx, network, "memory_growth:"+under, map[string]any{
		"memory_required": 512, "since": old, "task_id": uuid.NewString(),
		"question": map[string]any{
			"root": claim.OpenRoot(globalconfig.V0Version, operatorTopic), "node_id": "UNDER", "attempts": 1, "opened_at": old,
			"evidence": map[string]any{"memory_kills": 1, "topic_assignments": 1},
			"details": map[string]any{
				"topic": "pick", "artifact_ref": under, "node_id": "UNDER", "memory_required": 256, "memory_requested": 512,
				"sidecar_memory": 32, "fleet_capacity": 1700, "memory_auto_share": 0.25, "operator_slot": false,
			},
		},
	}, catalog.Write{})
	g.attempt()
	if !eventually(t, 5*time.Second, func() bool {
		k, _ := g.key()
		at, _ := k.Question["opened_at"].(string)
		opened, _ := time.Parse(time.RFC3339Nano, at)
		return time.Since(opened) < time.Minute
	}) {
		k, _ := g.key()
		t.Errorf("the attempt counts from %v", k.Question["opened_at"])
	}
}

// A raise that fails halfway keeps its key, and a later cycle finishes it with
// the replacement already up (architecture §3.13.10).
func TestMemoryGrowthRaiseRetried(t *testing.T) {
	g := newGrowth(t)
	decisions := g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	g.attempt()
	stick := func(err error) {
		g.driver.mu.Lock()
		g.driver.stuck = err
		g.driver.mu.Unlock()
	}
	stick(errors.New("the engine does not answer"))
	decisions <- "raise"
	if !eventually(t, 15*time.Second, func() bool { return g.driver.actCount() == 1 }) {
		t.Fatal("the replacement did not come up")
	}
	time.Sleep(500 * time.Millisecond)
	if k, ok := g.key(); !ok || k.Decision != "raise" || !g.running("UNDER") {
		t.Fatalf("after the failure: %v %+v", ok, k)
	}
	stick(nil)
	if !eventually(t, 15*time.Second, func() bool { _, ok := g.key(); return !ok }) {
		t.Fatal("the raise was not retried")
	}
	if g.running("UNDER") || g.driver.actCount() != 1 {
		t.Errorf("the fleet %+v, acts %d", g.driver.fleet, g.driver.actCount())
	}
}

// A remove stamped while the operator's node_provision runs archives N and
// does not outlive it: the act reverses the decision (architecture §3.13.10).
func TestMemoryGrowthProvisionedMeanwhile(t *testing.T) {
	g := newGrowth(t)
	decisions := g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.asks()
	g.attempt()
	g.driver.mu.Lock()
	g.driver.onProvision = func() {
		decisions <- "remove"
		if !eventually(t, 10*time.Second, func() bool { k, _ := g.key(); return k.Decision == "remove" }) {
			t.Error("remove was not stamped")
		}
	}
	g.driver.mu.Unlock()
	if typ, data := g.outcome(g.send(request{targetTopic: "pick", artifactRef: under})); typ != bus.TypeCompleted {
		t.Fatalf("%s %v", typ, data)
	}
	if !eventually(t, 15*time.Second, func() bool { _, ok := g.key(); return !ok }) {
		k, _ := g.key()
		t.Fatalf("the key stays: %+v", k)
	}
	if g.running("UNDER") || !g.running("UNODE1") {
		t.Errorf("the fleet %+v", g.driver.fleet)
	}
}

// slotted gives UNDER a slot only the operator associates.
func (g *growth) slotted() {
	g.driver.mu.Lock()
	g.driver.fleet[0].EgressGrants = []signing.Grant{{Slot: "pay", Entry: "paid"}}
	g.driver.mu.Unlock()
}

// A node with a slot only the operator associates is asked about too: raise
// leaves the reservation for their node_provision and N running. A raise
// within memory_auto_share does the same without asking (architecture §3.13.4,
// §3.13.10).
func TestMemoryGrowthOperatorSlot(t *testing.T) {
	g := newGrowth(t, func(v globalconfig.Values) {
		paid := map[string]any{}
		json.Unmarshal(egress.EmbeddingsEntry("http://paid.test"), &paid)
		paid["grant_scope"] = egress.ScopeProvision
		testnet.Set(v, map[string]any{"egress_registry": map[string]any{
			"embeddings": egress.EmbeddingsEntry("http://embeddings.test"), "paid": paid,
		}})
	})
	decisions := g.operator()
	g.node("UNDER", under, 0.5, nil)
	g.slotted()
	g.asks()
	if _, d := g.attempt(); d["details"].(map[string]any)["operator_slot"] != true {
		t.Errorf("the query %v", d)
	}
	decisions <- "raise"
	if !eventually(t, 15*time.Second, func() bool { _, ok := g.key(); return !ok }) {
		t.Fatal("the key was not cleared")
	}
	if !g.running("UNDER") || g.driver.actCount() != 0 || g.reservation() != 512 {
		t.Errorf("the fleet %+v, the reservation %d", g.driver.fleet, g.reservation())
	}

	g.cat.PutRecord(g.Ctx, network, "memory:"+under, map[string]int64{"memory_required": 256}, catalog.Write{})
	g.capacity(10000)
	if data := g.death(); data["reason"] != spawner.ReasonOperatorSlot || g.reservation() != 512 || !g.running("UNDER") {
		t.Errorf("within memory_auto_share: %v, the reservation %d", data, g.reservation())
	}
}
