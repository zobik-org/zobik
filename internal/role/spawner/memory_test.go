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

// capacity sets the fake fleet's capacity, in MB.
func (c *comparison) capacity(mb int64) {
	c.driver.mu.Lock()
	c.driver.capacityMB = mb
	c.driver.mu.Unlock()
}

// reservation is under's effective reservation in the Catalog, zero if absent.
func (c *comparison) reservation() int64 {
	var r struct {
		MemoryRequired int64 `json:"memory_required"`
	}
	c.cat.Record(c.Ctx, network, "memory:"+under, &r)
	return r.MemoryRequired
}

// A death by memory multiplies by memory_growth_factor the reservation N runs
// with, raises the entry's effective reservation to it and replaces N with
// another instance at N's floor and that reservation, evicting a free node to
// make room; N is archived with memory_exhausted (architecture §3.13.10).
func TestMemoryRaise(t *testing.T) {
	c := newComparison(t, func(v globalconfig.Values) { testnet.Set(v, map[string]any{"memory_auto_share": 1}) })
	c.node("UNDER", under, 0.5, nil)
	c.node("UFAR", far, 0.5, nil)
	// 288 + 288 run, and the raised node needs 512 + 32: it fits only
	// evicting.
	c.capacity(1000)
	time.Sleep(1500 * time.Millisecond) // the start's window, a task_lease_ttl

	typ, data := c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("%s %v", typ, data)
	}
	if c.driver.actCount() != 1 || c.driver.acts[0].Entry.ArtifactRef != under || c.driver.acts[0].MemoryMB != 512 ||
		c.driver.acts[0].Floor == nil || *c.driver.acts[0].Floor != 0.5 {
		t.Fatalf("the acts %+v", c.driver.acts)
	}
	if c.reservation() != 512 {
		t.Errorf("the effective reservation %d", c.reservation())
	}
	if c.running("UNDER") || c.running("UFAR") || !c.running("UNODE1") {
		t.Errorf("the fleet %+v", c.driver.fleet)
	}
	if row, ok := c.floorRow(under, "0.5"); !ok || row.TriggerReason != "memory_exhausted" {
		t.Errorf("N's row %v %+v", ok, row)
	}
}

// An instance that runs below an effective reservation another death already
// raised is replaced with it, without raising it again; one whose review comes
// back with an instance at its floor and the reservation already running is
// archived without another (architecture §3.13.10).
func TestMemoryRaiseOnce(t *testing.T) {
	c := newComparison(t)
	c.cat.PutRecord(c.Ctx, network, "memory:"+under, map[string]int64{"memory_required": 1024}, catalog.Write{})
	c.node("UNDER", under, 0.5, nil)
	typ, data := c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived {
		t.Fatalf("%s %v", typ, data)
	}
	if c.driver.actCount() != 1 || c.driver.acts[0].MemoryMB != 1024 || c.reservation() != 1024 {
		t.Fatalf("the acts %+v, the reservation %d", c.driver.acts, c.reservation())
	}

	c.node("UNDER", under, 0.5, nil)
	typ, data = c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.driver.actCount() != 1 || c.running("UNDER") || !c.running("UNODE1") {
		t.Fatalf("with the instance running: %s %v, acts %d", typ, data, c.driver.actCount())
	}
}

// Above memory_auto_share of the capacity the Spawner stamps the entry's
// reservation-raise key, N keeps running with its reservation, and the
// reviews of its deaths close no_action with memory_growth; the library
// carries the key (architecture §3.13.10).
func TestMemoryGrowthAsks(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	// 512 + 32 is above a quarter of 1700 and fits in it.
	c.capacity(1700)
	for range 2 {
		typ, data := c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
		if typ != bus.TypeCompleted || data["action"] != spawner.ActionNoAction || data["reason"] != spawner.ReasonMemoryGrowth ||
			data["snooze_until"] != float64(86400000) {
			t.Fatalf("%s %v", typ, data)
		}
	}
	if c.driver.actCount() != 0 || !c.running("UNDER") || c.reservation() != 0 {
		t.Fatalf("acts %d, the reservation %d", c.driver.actCount(), c.reservation())
	}
	var key struct {
		MemoryRequired int64     `json:"memory_required"`
		Since          time.Time `json:"since"`
		TaskID         string    `json:"task_id"`
	}
	if _, ok, _ := c.cat.Record(c.Ctx, network, "memory_growth:"+under, &key); !ok || key.MemoryRequired != 512 || key.Since.IsZero() || key.TaskID != "" {
		t.Errorf("the key %v %+v", ok, key)
	}
}

// Above the capacity the Spawner archives N with memory_exceeded, which keeps
// the entry out of vacancy, and the entry keeps the raised reservation
// (architecture §3.13.10).
func TestMemoryExceeded(t *testing.T) {
	c := newComparison(t)
	c.node("UNDER", under, 0.5, nil)
	c.capacity(500)
	typ, data := c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.driver.actCount() != 0 || c.running("UNDER") {
		t.Fatalf("%s %v, acts %d", typ, data, c.driver.actCount())
	}
	if row, ok := c.floorRow(under, "0.5"); !ok || row.TriggerReason != "memory_exceeded" {
		t.Errorf("N's row %v %+v", ok, row)
	}
	if c.reservation() != 512 {
		t.Errorf("the effective reservation %d", c.reservation())
	}
}

// An instance that runs below an effective reservation that no longer fits in
// the capacity is archived with memory_exceeded too, without raising it
// (architecture §3.13.10).
func TestMemoryExceededSibling(t *testing.T) {
	c := newComparison(t)
	c.cat.PutRecord(c.Ctx, network, "memory:"+under, map[string]int64{"memory_required": 1024}, catalog.Write{})
	c.node("UNDER", under, 0.5, nil)
	c.capacity(1000)
	typ, data := c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.driver.actCount() != 0 || c.running("UNDER") {
		t.Fatalf("%s %v, acts %d", typ, data, c.driver.actCount())
	}
	if row, ok := c.floorRow(under, "0.5"); !ok || row.TriggerReason != "memory_exceeded" || c.reservation() != 1024 {
		t.Errorf("N's row %v %+v, the reservation %d", ok, row, c.reservation())
	}
}

// A death whose reservation does not fit in the capacity removes N without
// asking, even with the reservation-raise key stamped (architecture §3.13.10).
func TestMemoryExceededWhileAsking(t *testing.T) {
	c := newComparison(t)
	c.cat.PutRecord(c.Ctx, network, "memory_growth:"+under, map[string]any{"memory_required": 512, "since": time.Now()}, catalog.Write{})
	c.node("UNDER", under, 0.5, nil)
	c.capacity(500)
	typ, data := c.reviewed("memory_exhausted", vector(10, 0.2, 1, 100))
	if typ != bus.TypeCompleted || data["action"] != spawner.ActionArchived || c.running("UNDER") {
		t.Fatalf("%s %v", typ, data)
	}
	if row, ok := c.floorRow(under, "0.5"); !ok || row.TriggerReason != "memory_exceeded" {
		t.Errorf("N's row %v %+v", ok, row)
	}
}
