package taskbroker

import (
	"context"
	"testing"
	"time"

	"github.com/google/uuid"
)

// earlyWorker runs ops on the "echo" worker of a broker whose auction_timeout
// is timeout.
func earlyWorker(t *testing.T, timeout time.Duration) func(op func(w *worker)) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	b := &broker{ctx: ctx, workers: map[string]*worker{}}
	b.params.Store(&params{auctionTimeout: timeout})
	return func(op func(w *worker)) {
		done := make(chan struct{})
		b.do("echo", func(_ context.Context, w *worker) { op(w); close(done) })
		<-done
	}
}

// Each kept proposal expires auction_timeout after its own arrival, and a
// quiet topic drops them by its sweep (implementation §1.2.7).
func TestEarlyExpiry(t *testing.T) {
	run := earlyWorker(t, 300*time.Millisecond)
	run(func(w *worker) {
		w.keepEarly("T", proposal{identity: "A"})
		w.arrivals[0].at = w.arrivals[0].at.Add(-290 * time.Millisecond)
		w.early["T"]["A"] = kept{proposal: w.early["T"]["A"].proposal, at: w.arrivals[0].at}
		w.keepEarly("T", proposal{identity: "B"})
		w.pruneEarly(time.Now().Add(20 * time.Millisecond))
		if _, ok := w.early["T"]["A"]; ok {
			t.Error("A outlived auction_timeout")
		}
		if _, ok := w.early["T"]["B"]; !ok {
			t.Error("B expired with A")
		}
	})
	time.Sleep(time.Second)
	run(func(w *worker) {
		if len(w.early) != 0 || len(w.arrivals) != 0 {
			t.Errorf("a quiet topic holds %d tasks", len(w.early))
		}
	})
}

// A topic keeps at most maxEarly proposals (implementation §1.2.7).
func TestEarlyBound(t *testing.T) {
	run := earlyWorker(t, time.Minute)
	run(func(w *worker) {
		for i := 0; i < 2*maxEarly; i++ {
			w.keepEarly(uuid.NewString(), proposal{identity: "C"})
		}
		if len(w.arrivals) != maxEarly || len(w.early) != maxEarly {
			t.Errorf("%d kept proposals", len(w.arrivals))
		}
	})
}
