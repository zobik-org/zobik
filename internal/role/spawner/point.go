package spawner

import (
	"context"
	"encoding/json"
	"log"
	"time"

	"github.com/google/uuid"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
)

// TopicNodeQuery is the Network Monitor's query, whose point form returns a
// node's signal vector (architecture §3.12.3).
const TopicNodeQuery = "node_query"

// reading is what the point form returns of a node: its signal vector and its
// topic_assignments (architecture §3.12.3).
type reading struct {
	Signals          json.RawMessage `json:"signals"`
	TopicAssignments int             `json:"topic_assignments"`
}

// pointWait bounds how long the Spawner waits for a point query's close:
// archiving without it archives without the snapshot (implementation §1.2.4),
// and a comparison without it lacks that node's live signals (implementation
// §4.3).
const pointWait = 10 * time.Second

// pointQuery asks the Network Monitor for the node's signal vector through the
// point form of node_query: before decommissioning it, because the Network
// Monitor lets go of a node when it leaves the roster (implementation §1.2.4),
// and to measure a running node in a comparison (implementation §4.3). The
// query is a subtask of request, the task the Spawner holds—the operator's
// request, the vacant task or the review—; the renewal holds none, so it
// passes nil and the query goes in a trace the Spawner opens for it and closes
// when the query closes (architecture §3.5.1). It returns nil if the query
// does not close with the vector within pointWait: for archiving, the cheap
// half-failure of architecture §3.13.3.
func (s *spawner) pointQuery(ctx context.Context, request *claim.Assignment, n Running) *reading {
	taskID := uuid.NewString()
	data := map[string]any{
		"topic": TopicNodeQuery, "requester_identity": s.rt.ID,
		"node_id": n.NodeID, "target_topic": n.Topic,
	}
	var root *claim.Root
	var inherited map[string]any
	if request != nil {
		inherited = request.Inherited()
	} else {
		r := claim.OpenRoot(s.head.Load().ConfigVersion, TopicNodeQuery)
		root, inherited = &r, r.Inherited()
	}
	for k, v := range inherited {
		data[k] = v
	}
	e, err := bus.NewEvent(bus.TypeAnnounced, s.rt.ID, taskID, data)
	if err != nil {
		log.Printf("spawner: the point query on %s: %v", n.NodeID, err)
		return nil
	}
	if root != nil {
		root.Announce(e)
	} else {
		e.TraceParent, e.ConfigVersion = request.ChildTraceParent(), request.Assigned.ConfigVersion
	}
	if err := e.ValidateTopic(); err != nil {
		log.Printf("spawner: the point query on %s: %v", n.NodeID, err)
		return nil
	}

	closed := make(chan *bus.Event, 1)
	s.qmu.Lock()
	s.queries[taskID] = closed
	s.qmu.Unlock()
	forget := func() {
		s.qmu.Lock()
		delete(s.queries, taskID)
		s.qmu.Unlock()
	}
	wait, cancel := context.WithTimeout(ctx, pointWait)
	defer cancel()
	if err := bus.Publish(wait, s.js, bus.SubjectAnnounced(TopicNodeQuery), e); err != nil {
		forget()
		log.Printf("spawner: the point query on %s: %v", n.NodeID, err)
		return nil
	}
	select {
	case c := <-closed:
		forget()
		if root != nil {
			s.closeRoot(ctx, root, n)
		}
		var d struct {
			reading
			FailureReason string `json:"failure_reason"`
		}
		_ = json.Unmarshal(c.Data, &d) // a field of another type reads as absent
		if c.Type != bus.TypeCompleted || c.ValidateTopic() != nil || d.Signals == nil {
			log.Printf("spawner: the point query on %s: the query closed %s: %s", n.NodeID, c.Type, d.FailureReason)
			return nil
		}
		return &d.reading
	case <-wait.Done():
		log.Printf("spawner: the point query on %s: the query did not close within %v", n.NodeID, pointWait)
		if root == nil {
			forget()
			return nil
		}
		// A root closes after its subtask (architecture §3.9.1): the trace
		// waits for the query's close beyond the act that asked for it, which
		// returns now, and for at most rootWait.
		go func() {
			defer forget()
			select {
			case <-closed:
			case <-time.After(rootWait):
			}
			s.closeRoot(ctx, root, n)
		}()
		return nil
	}
}

// rootWait bounds how long the trace of a snapshot query that did not close in
// time waits for that close before its root is closed anyway.
const rootWait = 10 * time.Minute

// closeRoot closes the trace the Spawner opened for a snapshot query
// (architecture §3.5.1).
func (s *spawner) closeRoot(ctx context.Context, root *claim.Root, n Running) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), opTimeout)
	defer cancel()
	if err := root.Close(ctx, s.js, s.rt.ID); err != nil {
		log.Printf("spawner: closing the trace of the snapshot of %s: %v", n.NodeID, err)
	}
}

// queryClosed hands the close of a query the Spawner opened to whoever waits
// for it.
func (s *spawner) queryClosed(e *bus.Event) {
	s.qmu.Lock()
	closed := s.queries[e.Subject]
	s.qmu.Unlock()
	if closed != nil {
		select {
		case closed <- e:
		default:
		}
	}
}
