package spawner_test

import (
	"testing"
	"time"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role/catalog"
	"zobik.org/zobik/internal/role/spawner"
	"zobik.org/zobik/internal/testnet"
)

// usage is a healthy vector with win_rate, or without it when winRate is nil.
func usage(winRate any, margin float64) map[string]any {
	v := vector(10, margin, 1, 100)
	if winRate != nil {
		v["win_rate"] = winRate
	}
	return v
}

// narrowed writes a row of under's floor history at floor archived for
// outer_gradient at.
func (c *comparison) narrowed(floor string, at time.Time) {
	c.cat.PutRecord(c.Ctx, network, "floor:"+under+":"+floor,
		map[string]any{"trigger_reason": "outer_gradient", "model_id": c.driver.modelID, "archived_at": at}, catalog.Write{})
}

// A low_usage with win_rate below high_win_rate, undefined, or on an N that
// violates the constraint archives N with that trigger_reason (architecture
// §3.13.4).
func TestLowUsageArchives(t *testing.T) {
	for name, v := range map[string]map[string]any{
		"low win_rate":       usage(0.4, 0.2),
		"undefined win_rate": usage(nil, 0.2),
		"violates":           usage(0.9, -0.1),
	} {
		t.Run(name, func(t *testing.T) {
			c := newComparison(t)
			c.node("UNDER", under, 0.5, nil)
			typ, data := c.reviewed("low_usage", v)
			if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.running("UNDER") || c.driver.actCount() != 0 {
				t.Fatalf("%s %v, acts %d", typ, data, c.driver.actCount())
			}
			if row, ok := c.floorRow(under, "0.5"); !ok || row.TriggerReason != "low_usage" {
				t.Errorf("the row %v %+v", ok, row)
			}
		})
	}
}

// A low_usage with win_rate at or above high_win_rate provisions as a marked
// candidate another instance of N's entry with the floor lowered by
// similarity_floor_step, consuming no counter, and snoozes N. While that
// instance matures, the pair is in a trial and the next low_usage of N
// snoozes again (architecture §3.13.4, §3.13.5; implementation §4.4).
func TestWidening(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	typ, data := c.reviewed("low_usage", usage(0.9, 0.2))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed || !c.running("UNDER") {
		t.Fatalf("%s %v", typ, data)
	}
	if c.driver.actCount() != 1 || c.driver.acts[0].Entry.ArtifactRef != under ||
		c.driver.acts[0].Floor == nil || *c.driver.acts[0].Floor != 0.45 {
		t.Fatalf("the acts %+v", c.driver.acts)
	}
	if !c.cat.has("candidate:UNODE1") {
		t.Error("the widened instance is not marked")
	}
	if n := c.niche(); n.SuccessiveCandidates != 0 || n.SuccessiveReviews != 0 {
		t.Errorf("the niche's counters: %+v", n)
	}

	c.monitor.set("UNODE1", immatureVector(2))
	if typ, data := c.reviewed("low_usage", usage(0.5, 0.2)); typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed {
		t.Fatalf("with the trial under way: %s %v", typ, data)
	}
	if c.driver.actCount() != 1 || !c.running("UNDER") {
		t.Errorf("the acts %+v, the fleet %+v", c.driver.acts, c.driver.fleet)
	}

	// Once the widened instance matures, the low win_rate archives N.
	c.monitor.set("UNODE1", vector(10, 0.2, 1, 100))
	if typ, data := c.reviewed("low_usage", usage(0.5, 0.2)); typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("with the trial over: %s %v", typ, data)
	}
	if c.running("UNDER") || !c.running("UNODE1") || c.cat.has("candidate:UNODE1") {
		t.Errorf("the fleet %+v", c.driver.fleet)
	}
}

// The widening does not provision a floor equal to or lower than one a
// narrowing gave up within evidence_staleness: it closes no_action without
// backoff. Past evidence_staleness it widens (architecture §3.13.4).
func TestWideningUndoesNarrowing(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.narrowed("0.45", time.Now())
	typ, data := c.reviewed("low_usage", usage(0.9, 0.2))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction || data["reason"] != spawner.ReasonUndoesNarrowing ||
		data["snooze_until"] != float64(86400000) || c.driver.actCount() != 0 {
		t.Fatalf("%s %v, acts %d", typ, data, c.driver.actCount())
	}

	c.narrowed("0.45", time.Now().Add(-10*365*24*time.Hour))
	if typ, data := c.reviewed("low_usage", usage(0.9, 0.2)); typ != bus.TypeCompleted || data["action"] != spawner.ActionSnoozed || c.driver.actCount() != 1 {
		t.Fatalf("with the evidence expired: %s %v", typ, data)
	}
}

// An outer_gradient provisions another instance of N's entry with the floor
// raised by similarity_floor_step, unmarked, and when it is ready archives N
// with that trigger_reason. Without room it evicts a free node, never N
// (architecture §3.13.4, §3.13.10).
func TestNarrowing(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("UFAR", far, 0.5, nil)
	c.driver.mu.Lock()
	c.driver.capacityMB = 2 * nodeMB
	c.driver.mu.Unlock()
	time.Sleep(1500 * time.Millisecond) // the start's window, a task_lease_ttl

	typ, data := c.reviewed("outer_gradient", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("%s %v", typ, data)
	}
	if c.driver.actCount() != 1 || c.driver.acts[0].Entry.ArtifactRef != under ||
		c.driver.acts[0].Floor == nil || *c.driver.acts[0].Floor != 0.55 {
		t.Fatalf("the acts %+v", c.driver.acts)
	}
	if c.running("UNDER") || c.running("UFAR") || !c.running("UNODE1") || c.cat.has("candidate:UNODE1") {
		t.Errorf("the fleet %+v", c.driver.fleet)
	}
	if row, ok := c.floorRow(under, "0.5"); !ok || row.TriggerReason != "outer_gradient" {
		t.Errorf("N's row %v %+v", ok, row)
	}
	if row, ok := c.floorRow(far, "0.5"); !ok || row.TriggerReason != spawner.TriggerCapacityEviction {
		t.Errorf("the evicted node's row %v %+v", ok, row)
	}
}

// A narrowing whose review comes back with the narrowed instance already
// running archives N without bringing up another one; a widening whose floor
// an instance of the entry already runs at or below archives N, the surplus
// one (architecture §3.13.4).
func TestFloorAlreadyRunning(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.node("UNARROW", under, 0.55, vector(10, 0.2, 1, 100))
	typ, data := c.reviewed("outer_gradient", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.driver.actCount() != 0 || c.running("UNDER") {
		t.Fatalf("narrowing: %s %v, acts %d", typ, data, c.driver.actCount())
	}

	c.node("UWIDE", under, 0.5, vector(10, 0.2, 1, 100))
	typ, data = c.reviewOf("UNARROW", "low_usage", usage(0.9, 0.2))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.driver.actCount() != 0 || c.running("UNARROW") {
		t.Fatalf("widening: %s %v, acts %d", typ, data, c.driver.actCount())
	}
}

// A similarity_floor_step the rounding to similarity_precision_decimals
// cancels fails the review instead of provisioning a copy of N
// (implementation §4.4).
func TestFloorStepCancelled(t *testing.T) {
	c := newComparison(t, func(v globalconfig.Values) {
		testnet.Set(v, map[string]any{"similarity_floor_step": 0.00001})
	})
	c.node("UNDER", under, 0.5, nil)
	if typ, data := c.reviewed("outer_gradient", vector(10, 0.2, 1, 100)); typ != bus.TypeFailed || c.driver.actCount() != 0 || !c.running("UNDER") {
		t.Fatalf("%s %v, acts %d", typ, data, c.driver.actCount())
	}
}
