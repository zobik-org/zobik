//go:build e2e

package e2e

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"regexp"
	"testing"
	"time"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/console"
	"zobik.org/zobik/internal/role/spawner"
)

// El ciclo de vida: echo and backwards are neighbor entries on intake, because
// backwards claims echo's capability, and it repeats the text backwards. echo
// runs, gathers clean observations and the operator removes it, which writes
// its snapshot; backwards is provisioned with zobik node provision. The person
// rejects backwards' outcomes in the panel until it fires low_score, and the
// Spawner revives echo as the replacement candidate; once both mature, winning
// neighbor archives backwards (architecture §3.13.4, §3.13.5). The point query
// shows each one's vector.
func TestLifecycle(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 25*time.Minute)
	defer cancel()
	z := newNetwork(t, ctx)
	z.build(t, ctx, "images/zobik-sidecar.Dockerfile", "zobik-sidecar:dev")
	z.build(t, ctx, "test/e2e/embeddings/Dockerfile", embeddingsImage)
	link, _ := z.init(t, ctx)
	z.blueprint(t, ctx, "examples/blueprints/echo/Dockerfile", "zobik-echo:dev")
	z.blueprint(t, ctx, "test/e2e/backwards/Dockerfile", "zobik-backwards:e2e")
	p := signIn(t, ctx, link)

	echo := filepath.Join(z.root, "examples/blueprints/echo/blueprint.json")
	backwards := filepath.Join(z.root, "test/e2e/backwards/blueprint.json")
	raw, err := os.ReadFile(echo)
	if err != nil {
		t.Fatal(err)
	}
	var b struct {
		CapabilityText string `json:"capability_text"`
	}
	if err := json.Unmarshal(raw, &b); err != nil {
		t.Fatal(err)
	}
	// The two entries share a vector, so each task falls in both radii with
	// the same similarity, and the draw splits them (architecture §3.7.5).
	text := "repeat this"
	same := []float32{1, 0}
	z.embeddings(t, ctx, map[string][]float32{documentPrefix + b.CapabilityText: same, queryPrefix + text: same})
	z.run(t, ctx, credentials, "config", "set",
		embeddingsRegistry,
		`embedding_model={"entry":"embeddings","model":"fake","document_prefix":"`+documentPrefix+`","query_prefix":"`+queryPrefix+`","max_text_size":8192}`)
	// The person answers in seconds, so the grace_period is short; three
	// observations make a node evaluable, and three of backwards come between
	// two of its reviews. Routine reviews stay out of the demo.
	z.run(t, ctx, credentials, "config", "set", "network_admission=open",
		"grace_period=20000", "quality_window=12", "min_observations=3", "node_review_snooze=3", "exploration_share=0")

	tap := z.start(t, ctx, "tap")
	waitFor(t, tap, regexp.MustCompile(`^tap: listening`))
	reviews := reviewCloses(tapEvents(tap))

	changed := p.events(t, ctx)
	var conv console.Conversation
	p.call(t, ctx, http.MethodPost, console.PathConversations, nil, http.StatusCreated, &conv)
	// ask writes the request and answers each attempt's outcome: it accepts
	// echo's and rejects backwards', which reopens the entry subtask
	// (architecture §3.5.4). It returns how many outcomes it rejected.
	ask := func() (rejected int) {
		t.Helper()
		request := p.send(t, ctx, conv.ID, text)
		for {
			outcome := p.wait(t, ctx, changed, conv.ID, func(m *console.Message) bool {
				return m.Kind == console.KindOutcome && m.TraceID == request.TraceID && m.State == console.StateAwaiting
			})
			switch outcome.Text {
			case text:
				p.accept(t, ctx, conv.ID, outcome)
				return rejected
			case reverse(text):
				p.reject(t, ctx, outcome, "it is backwards")
				rejected++
			default:
				t.Fatalf("the outcome of %q: %+v", text, outcome)
			}
		}
	}

	// echo gathers clean observations, and the operator removes it: the row of
	// its floor keeps the snapshot (architecture §3.13.3).
	first, _ := z.provision(t, ctx, bus.TopicIntake, echo)
	echoRef := z.register(t, ctx, bus.TopicIntake, echo)
	for range 3 {
		if n := ask(); n > 0 {
			t.Fatalf("echo alone had %d outcomes rejected", n)
		}
	}
	if v := z.vector(t, ctx, first, 3); v.Score == nil || *v.Score != 1 {
		t.Errorf("echo's vector: %+v", v)
	}
	z.run(t, ctx, credentials, "node", "remove", first)
	var lib library
	z.query(t, ctx, &lib, "catalog", "list")
	if row := lastRow(t, lib.entry(echoRef)); row.TriggerReason != spawner.TriggerOperatorRemoval || row.Snapshot.NObservations != 3 {
		t.Errorf("echo's floor-history row: %+v", row)
	}

	// backwards answers alone, and each rejection is a reopen: at
	// min_observations it violates the constraint, fires low_score, and the
	// Spawner revives echo from its snapshot as the replacement candidate,
	// which ends the chain of rejections by answering right.
	bad, _ := z.provision(t, ctx, bus.TopicIntake, backwards)
	backwardsRef := z.register(t, ctx, bus.TopicIntake, backwards)
	if n := ask(); n < 3 {
		t.Fatalf("backwards had only %d outcomes rejected", n)
	}
	var r review
	select {
	case r = <-reviews:
	case <-time.After(2 * time.Minute):
		t.Fatal("backwards was not reviewed")
	}
	if r.node != bad || r.trigger != "low_score" || r.action != "snoozed" {
		t.Fatalf("the first review: %+v", r)
	}
	if v := z.vector(t, ctx, bad, 3); v.Score == nil || *v.Score >= 0.5 {
		t.Errorf("backwards' vector: %+v", v)
	}
	var census struct {
		Nodes []struct {
			NodeID      string `json:"node_id"`
			ArtifactRef string `json:"artifact_ref"`
		} `json:"nodes"`
	}
	z.query(t, ctx, &census, "node", "list")
	var revived string
	for _, n := range census.Nodes {
		if n.ArtifactRef == echoRef {
			revived = n.NodeID
		}
	}
	if len(census.Nodes) != 2 || revived == "" {
		t.Fatalf("census after the replacement: %+v", census.Nodes)
	}

	// The two split the requests. Each review of backwards before echo matures
	// finds an immature neighbor; the first one after, a neighbor that
	// satisfies the constraint, which beats backwards under disqualification.
	for i := 0; ; i++ {
		if i == 30 {
			t.Fatal("backwards was not archived")
		}
		ask()
		select {
		case r = <-reviews:
		default:
			continue
		}
		if r.node != bad || r.trigger != "low_score" {
			t.Fatalf("a review: %+v", r)
		}
		if r.action == "archived" {
			break
		}
		if r.action != "snoozed" {
			t.Fatalf("a review of backwards before echo matured: %+v", r)
		}
	}
	if v := z.vector(t, ctx, revived, 3); v.Score == nil || *v.Score != 1 {
		t.Errorf("the revived echo's vector: %+v", v)
	}
	z.query(t, ctx, &census, "node", "list")
	if len(census.Nodes) != 1 || census.Nodes[0].NodeID != revived {
		t.Errorf("census after winning neighbor: %+v", census.Nodes)
	}
	z.query(t, ctx, &lib, "catalog", "list")
	if e := lib.entry(echoRef); e == nil || e.State != "active" {
		t.Errorf("echo in the library: %+v", e)
	}
	if e := lib.entry(backwardsRef); e == nil || e.State != "archived" {
		t.Errorf("backwards in the library: %+v", e)
	} else if row := lastRow(t, e); row.TriggerReason != "low_score" || row.Snapshot.Score == nil || *row.Snapshot.Score >= 0.5 {
		t.Errorf("backwards' floor-history row: %+v", row)
	}
}

// reject shows the outcome and rejects it with reason.
func (p *panel) reject(t *testing.T, ctx context.Context, outcome *console.Message, reason string) {
	t.Helper()
	p.shown(t, ctx, outcome.TaskID)
	p.call(t, ctx, http.MethodPost, console.PathAnswers,
		console.Answer{TaskID: outcome.TaskID, Decision: "reject", FailureReason: reason}, http.StatusNoContent, nil)
}

func reverse(s string) string {
	r := []rune(s)
	for i, j := 0, len(r)-1; i < j; i, j = i+1, j-1 {
		r[i], r[j] = r[j], r[i]
	}
	return string(r)
}

// vector is what the test reads of a node's signal vector.
type vector struct {
	NObservations int      `json:"n_observations"`
	Score         *float64 `json:"score"`
}

// vector reads node's vector with the point query of zobik node metrics, once
// at least n of its observations are classified.
func (z *network) vector(t *testing.T, ctx context.Context, node string, n int) vector {
	t.Helper()
	timeout := time.After(2 * time.Minute)
	for {
		var point struct {
			Signals vector `json:"signals"`
		}
		z.query(t, ctx, &point, "node", "metrics", node)
		if point.Signals.NObservations >= n {
			return point.Signals
		}
		select {
		case <-time.After(2 * time.Second):
		case <-timeout:
			t.Fatalf("%s did not reach %d observations: %+v", node, n, point.Signals)
		}
	}
}

// floorHistoryRow is what the test reads of a row of an entry's floor history.
type floorHistoryRow struct {
	TriggerReason string `json:"trigger_reason"`
	Snapshot      vector `json:"snapshot"`
}

// lastRow is the entry's most recently archived floor-history row.
func lastRow(t *testing.T, e *libraryEntry) floorHistoryRow {
	t.Helper()
	if e == nil || len(e.FloorHistory) == 0 {
		t.Fatalf("no floor history: %+v", e)
	}
	var last floorHistoryRow
	var at time.Time
	for _, raw := range e.FloorHistory {
		var row struct {
			floorHistoryRow
			ArchivedAt time.Time `json:"archived_at"`
		}
		if err := json.Unmarshal(raw, &row); err != nil {
			t.Fatal(err)
		}
		if !row.ArchivedAt.Before(at) {
			last, at = row.floorHistoryRow, row.ArchivedAt
		}
	}
	return last
}

// review is the close of a node_review, with what its announcement asked.
type review struct{ node, trigger, action string }

// reviewCloses reads the node_review closes from the events of zobik tap.
func reviewCloses(events <-chan tapEvent) <-chan review {
	out := make(chan review, 64)
	go func() {
		defer close(out)
		asked := map[string]review{}
		for e := range events {
			switch {
			case e.Type == bus.TypeAnnounced && e.topic() == "node_review":
				var d struct {
					NodeID        string `json:"node_id"`
					TriggerReason string `json:"trigger_reason"`
				}
				json.Unmarshal(e.Data, &d)
				asked[e.Subject] = review{node: d.NodeID, trigger: d.TriggerReason}
			case e.Type == bus.TypeCompleted || e.Type == bus.TypeFailed:
				r, ok := asked[e.Subject]
				if !ok {
					continue
				}
				delete(asked, e.Subject)
				r.action = e.Type
				if e.Type == bus.TypeCompleted {
					var d struct {
						Action string `json:"action"`
					}
					json.Unmarshal(e.Data, &d)
					r.action = d.Action
				}
				out <- r
			}
		}
	}()
	return out
}
