package channel_test

import (
	"encoding/json"
	"testing"
	"time"

	"github.com/nats-io/nats.go"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
)

// deliveryOf waits on ch for the delivery of the outcome of entry, nil if none
// comes within.
func deliveryOf(ch chan *nats.Msg, entry string, within time.Duration) *bus.Event {
	timeout := time.After(within)
	for {
		select {
		case m := <-ch:
			var e bus.Event
			_ = json.Unmarshal(m.Data, &e)
			var d struct {
				Kind     string `json:"kind"`
				Evidence struct {
					TaskID string `json:"task_id"`
				} `json:"evidence"`
			}
			_ = json.Unmarshal(e.Data, &d)
			if d.Kind == "result_delivery" && d.Evidence.TaskID == entry {
				return &e
			}
		case <-timeout:
			return nil
		}
	}
}

// While the trace carries the freeze mark, the outcome's delivery is not
// opened, across a restart; it opens once the mark is gone (architecture
// §3.15.3, implementation §1.2.12).
func TestDeliveryWaitsForFreeze(t *testing.T) {
	f := newEntryFixture(t, true)
	deliveries := f.Tap(bus.SubjectAnnounced("hitl_contact_user"))
	kv, err := f.JetStream(f.Conn(bus.TracingCollectorScope.Role, nil)).KeyValue(f.Ctx, bus.BucketContention)
	if err != nil {
		t.Fatal(err)
	}
	traceID, entry := f.request(f.client(f.ConsoleKey), "find it")
	e := f.announced(5*time.Second, subject(entry))
	if e == nil {
		t.Fatal("the entry subtask was not announced")
	}
	if _, err := kv.Put(f.Ctx, contention.FreezeKey(traceID), []byte(`{"task_id":"q"}`)); err != nil {
		t.Fatal(err)
	}
	f.complete(entry, e.TraceParent)
	if d := deliveryOf(deliveries, entry, 2*time.Second); d != nil {
		t.Fatal("the delivery was opened on a frozen trace")
	}
	f.stop()
	f.start()
	if d := deliveryOf(deliveries, entry, 2*time.Second); d != nil {
		t.Fatal("the delivery was opened on a frozen trace after a restart")
	}
	if err := kv.Delete(f.Ctx, contention.FreezeKey(traceID)); err != nil {
		t.Fatal(err)
	}
	if d := deliveryOf(deliveries, entry, 5*time.Second); d == nil {
		t.Fatal("the delivery was not opened once the trace was unfrozen")
	}
}
