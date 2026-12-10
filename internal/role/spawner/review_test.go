package spawner_test

import (
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role/spawner"
)

// await waits on closes for the terminal event of taskID.
func (f *fixture) await(closes chan *nats.Msg, taskID string, within time.Duration) (typ string, data map[string]any) {
	f.T.Helper()
	timeout := time.After(within)
	for {
		select {
		case m := <-closes:
			var e bus.Event
			json.Unmarshal(m.Data, &e)
			if e.Subject != taskID {
				continue
			}
			json.Unmarshal(e.Data, &data)
			return e.Type, data
		case <-timeout:
			f.T.Fatalf("%s did not close", taskID)
		}
	}
}

// review publishes a node_review on node toward requester, as the Network
// Monitor assembles it, and returns its TaskID.
func (f *fixture) review(node, targetTopic, reason string) string {
	f.T.Helper()
	return f.reviewWith(node, targetTopic, reason, map[string]any{"n_observations": 0, "notice_provenance": 0})
}

// reviewWith is review with the node's signal vector.
func (f *fixture) reviewWith(node, targetTopic, reason string, signals map[string]any) string {
	f.T.Helper()
	return f.reviewTask(uuid.NewString(), node, targetTopic, reason, signals)
}

// reviewTask is reviewWith under taskID.
func (f *fixture) reviewTask(taskID, node, targetTopic, reason string, signals map[string]any) string {
	f.T.Helper()
	data := map[string]any{
		"topic": spawner.TopicReview, "requester_identity": requester, "origin_audience": "operator",
		"node_id": node, "target_topic": targetTopic, "n_observations": signals["n_observations"],
		"topic_assignments": f.monitor.topicAssignments(node), "trigger_reason": reason,
		"signals":              signals,
		"reopens_by_requester": []any{},
	}
	e, err := bus.NewEvent(bus.TypeAnnounced, requester, taskID, data)
	if err != nil {
		f.T.Fatal(err)
	}
	e.TraceParent = "00-" + strings.ReplaceAll(uuid.NewString(), "-", "") + "-00f067aa0ba902b7-01"
	e.ConfigVersion = globalconfig.V0Version
	if err := bus.Publish(f.Ctx, f.JetStream(f.Conn(bus.PublishScope.Role, nil)), bus.SubjectAnnounced(spawner.TopicReview), e); err != nil {
		f.T.Fatal(err)
	}
	return taskID
}

// floorReason is the trigger_reason of echo's row at the default floor.
func (f *fixture) floorReason() (string, bool) {
	var row struct {
		TriggerReason string          `json:"trigger_reason"`
		Snapshot      json.RawMessage `json:"snapshot"`
	}
	_, ok, _ := f.cat.Record(f.Ctx, network, "floor:"+echo+":0.5", &row)
	return row.TriggerReason, ok && row.Snapshot != nil
}

// A node that emits a notice is reviewed for notice_provenance, and the
// Spawner archives it directly, with the snapshot and that trigger_reason in
// its floor's row; a vacancy on its topic does not choose its entry again
// (architecture §3.12.3, §3.13.2, §3.13.4).
func TestNoticeProvenance(t *testing.T) {
	f := newVacancy(t)
	node := f.provisioned()
	nm := f.ID("network_monitor")
	closes := f.Tap(bus.SubjectTerminal(bus.TypeCompleted, nm, spawner.TopicReview))
	announced := f.Tap(bus.SubjectAnnounced(spawner.TopicReview))

	// The notice counts once the node is in the Network Monitor's roster, so it
	// is published again until the review comes.
	js := f.JetStream(f.Conn(bus.PublishScope.Role, nil))
	var review bus.Event
	for deadline := time.Now().Add(30 * time.Second); review.Subject == ""; {
		if time.Now().After(deadline) {
			t.Fatal("no review")
		}
		e, err := bus.NewEvent(bus.TypeNotice, node, uuid.NewString(), map[string]any{"topic": "echo", "kind": "progress"})
		if err != nil {
			t.Fatal(err)
		}
		if err := bus.Publish(f.Ctx, js, bus.SubjectNotice("echo"), e); err != nil {
			t.Fatal(err)
		}
		select {
		case m := <-announced:
			json.Unmarshal(m.Data, &review)
		case <-time.After(2 * time.Second):
		}
	}

	typ, data := f.await(closes, review.Subject, 30*time.Second)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || data["snooze_until"] != nil {
		t.Fatalf("%s %v", typ, data)
	}
	if fleet, _ := f.driver.Fleet(f.Ctx); len(fleet) != 0 {
		t.Errorf("the fleet after archiving: %+v", fleet)
	}
	if reason, snapshot := f.floorReason(); reason != "notice_provenance" || !snapshot {
		t.Errorf("floor row %q, snapshot %v", reason, snapshot)
	}

	f.announce("echo", f.driver.modelID)
	time.Sleep(4 * time.Second)
	if c := f.driver.actCount(); c != 1 {
		t.Errorf("the vacancy provisioned the excluded entry: %d acts", c)
	}
}

// no_demand archives the node directly, and its entry stays available to
// vacancy (architecture §3.13.4).
func TestNoDemand(t *testing.T) {
	f := newVacancy(t)
	node := f.provisioned()
	closes := f.Tap("task.*." + requester + "." + spawner.TopicReview)

	typ, data := f.await(closes, f.review(node, "echo", "no_demand"), 30*time.Second)
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("%s %v", typ, data)
	}
	if reason, _ := f.floorReason(); reason != "no_demand" {
		t.Errorf("floor row %q", reason)
	}
	f.announce("echo", f.driver.modelID)
	if !eventually(t, 10*time.Second, func() bool { return f.driver.actCount() >= 2 }) {
		t.Error("the vacancy did not revive the entry")
	}
}

// The filters over identifiers close no_action, snoozed for no_action_snooze:
// a node this Spawner did not provision and a hitl_contact_* channel. A
// target_topic other than the node's is rejected, and a trigger_reason whose
// rule is not built fails the review without a code (architecture §3.13.4,
// implementation §5.9).
func TestReviewFilters(t *testing.T) {
	f := newVacancy(t)
	node := f.provisioned()
	closes := f.Tap("task.*." + requester + "." + spawner.TopicReview)
	head, _, err := globalconfig.Head(f.Ctx, f.Console)
	if err != nil {
		t.Fatal(err)
	}
	snooze := float64(head.Duration("no_action_snooze").Milliseconds())

	for _, c := range []struct {
		name, node, topic, reason string
		typ                       string
		want                      map[string]any
	}{
		{"structural", "USTRUCTURAL", "echo", "low_score", bus.TypeCompleted,
			map[string]any{"action": "no_action", "reason": "not_provisioned", "snooze_until": snooze}},
		{"channel", node, "hitl_contact_operator", "low_score", bus.TypeCompleted,
			map[string]any{"action": "no_action", "reason": "hitl_channel", "snooze_until": snooze}},
		{"another topic", node, "lookup", "no_demand", bus.TypeFailed,
			map[string]any{"failure_code": "request_invalid"}},
		{"unbuilt rule", node, "echo", "memory_exhausted", bus.TypeFailed,
			map[string]any{"failure_code": nil, "failure_reason": "the Spawner does not resolve memory_exhausted yet"}},
	} {
		typ, data := f.await(closes, f.review(c.node, c.topic, c.reason), 30*time.Second)
		if typ != c.typ {
			t.Errorf("%s: %s %v", c.name, typ, data)
			continue
		}
		for k, v := range c.want {
			if data[k] != v {
				t.Errorf("%s: %s = %v, want %v", c.name, k, data[k], v)
			}
		}
	}
	if fleet, _ := f.driver.Fleet(f.Ctx); len(fleet) != 1 {
		t.Errorf("a filter touched the fleet: %+v", fleet)
	}
}
