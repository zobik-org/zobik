package networkmonitor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"slices"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/signing"
)

// The query the role opens on a partition without coverage and its notice
// (architecture §3.15.7).
const (
	topicOperator       = signing.HITLPrefix + "operator"
	topicNetworkRisk    = "network_risk"
	kindCoverageLost    = "budget_coverage_lost"
	decisionWait        = "wait"
	decisionUncontained = "run_uncontained"
)

var coverageOptions = []string{decisionWait, decisionUncontained}

// keyCoverage prefixes the key of each root the role opened for a coverage
// question, by its TraceID (implementation §1.2.8).
const keyCoverage = "coverage_query."

// coverageQuery is a root the role opened for a coverage question: the attempts
// announced from it, in order, and the identity each was awarded to. Closed is
// its last attempt's close with no attempt after it: what is left is closing
// the root.
type coverageQuery struct {
	Root      claim.Root        `json:"root"`
	Attempts  []string          `json:"attempts"`
	Assignees map[string]string `json:"assignees,omitempty"`
	Closed    bool              `json:"closed,omitempty"`
}

func (q *coverageQuery) last() string { return q.Attempts[len(q.Attempts)-1] }

// coverage is what the role keeps in memory of the leases between two reads
// (implementation §1.2.8).
type coverage struct {
	// seen is the last value read of each live lease, by its key.
	seen map[string]contention.Lease
	// first is when each stretch without coverage was first seen so, by where
	// it starts; expiry, when it counts as without coverage.
	first, expiry map[string]time.Time
	// total is partitions_total as of the last read.
	total int
	// renewed is the last write of risk:coverage.
	renewed time.Time
}

// coverageEventID derives the id of an event the role publishes for a question
// attempt, so publishing it again after a failure is deduplicated by the stream.
func coverageEventID(taskID, what string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("zobik:network_monitor:"+what+":"+taskID)).String()
}

// watchCoverage reads the coverage leases and keeps risk:coverage with the
// question about the stretches of the ring without coverage: it opens the
// question, asks again about a partition the key does not name, renews the key
// while any stretch is without coverage and deletes it once the whole ring is
// covered (architecture §3.15.7, implementation §1.2.8).
func (m *monitor) watchCoverage(ctx context.Context, head *globalconfig.Record) error {
	ttl := head.Duration("coverage_lease_ttl")
	leases, err := contention.ListLeases(ctx, m.contention)
	if err != nil {
		return err
	}
	now := time.Now().UTC()
	lost, gaps := m.cov.read(leases, now, ttl)
	r, rev, err := contention.ReadRisk(ctx, m.contention)
	if err != nil {
		return err
	}
	switch {
	case len(gaps) == 0:
		if r == nil {
			return nil
		}
		log.Printf("network_monitor: the ring is covered again")
		if err := m.contention.Delete(ctx, contention.RiskCoverageKey); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		return nil
	case r == nil && len(lost) > 0:
		return m.openQuestion(ctx, head, nil, lost, time.Time{}, 0)
	case r == nil:
		return nil
	}
	var added []stretch
	for _, g := range lost {
		if p, ok := g.Start(); ok && !r.Names(p) {
			added = append(added, g)
		}
	}
	if len(added) > 0 {
		return m.openQuestion(ctx, head, r.Partitions, added, r.Since, rev)
	}
	if !r.Announced {
		return m.ask(ctx, head, *r, rev)
	}
	if now.Sub(m.cov.renewed) < ttl/3 {
		return nil
	}
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil && !errors.Is(err, jetstream.ErrKeyExists) {
		return err
	}
	m.cov.renewed = now
	return nil
}

// stretch is a stretch of the ring without coverage and its expiry.
type stretch struct {
	contention.Range
	expiry time.Time
}

// read brings the memory of the leases up to date and returns the stretches
// that count as without coverage, with their expiry, and every stretch outside
// a live range. A stretch counts at once if a lease that held its start
// disappeared, with that lease's last write plus ttl as its expiry; otherwise
// once it stays uncovered for ttl from when it was first seen so, which is its
// expiry (implementation §1.2.8).
func (c *coverage) read(leases []contention.Lease, now time.Time, ttl time.Duration) (lost []stretch, gaps []contention.Range) {
	live := map[string]contention.Lease{}
	ranges := make([]contention.Range, 0, len(leases))
	for _, l := range leases {
		live[l.Key] = l
		ranges = append(ranges, l.Range)
	}
	var vanished []contention.Lease
	for k, l := range c.seen {
		if _, ok := live[k]; !ok {
			vanished = append(vanished, l)
		}
	}
	c.seen = live
	gaps = contention.Uncovered(ranges)
	c.total = len(leases) + len(gaps)
	first, expiry := map[string]time.Time{}, map[string]time.Time{}
	for _, g := range gaps {
		f, ok := c.first[g.From]
		if !ok {
			f = now
		}
		first[g.From] = f
		x, counted := c.expiry[g.From]
		if !counted {
			if p, ok := g.Start(); ok {
				for _, l := range vanished {
					if l.Range.Contains(p) {
						x, counted = l.Written.Add(ttl), true
					}
				}
			}
		}
		if !counted && now.Sub(f) >= ttl {
			x, counted = f, true
		}
		if counted {
			expiry[g.From] = x
			lost = append(lost, stretch{Range: g, expiry: x})
		}
	}
	c.first, c.expiry = first, expiry
	return lost, gaps
}

// openQuestion opens a question over the partitions of the previous one and
// added, whose first attempt broadcasts the notices of added: the root's key
// first, then risk:coverage, write-if-absent or over the revision read, and
// then the announcement (architecture §3.15.2, implementation §1.2.8). since is
// the previous question's, which an older expiry lowers.
func (m *monitor) openQuestion(ctx context.Context, head *globalconfig.Record, previous []contention.Range, added []stretch, since time.Time, rev uint64) error {
	for _, p := range added {
		if since.IsZero() || p.expiry.Before(since) {
			since = p.expiry
		}
	}
	root := claim.OpenRoot(m.version, topicOperator)
	q := &coverageQuery{Root: root, Attempts: []string{uuid.NewString()}}
	if err := m.put(ctx, keyCoverage+root.TraceID, q); err != nil {
		return err
	}
	m.st.queries[root.TraceID] = q
	r := contention.Risk{TaskID: q.last(), Attempts: 1, Since: since, Partitions: slices.Clone(previous)}
	for _, p := range added {
		r.Partitions = append(r.Partitions, p.Range)
		r.Added = append(r.Added, p.Range)
	}
	value, _ := json.Marshal(r)
	var err error
	if rev == 0 {
		rev, err = m.contention.Create(ctx, contention.RiskCoverageKey, value)
	} else {
		rev, err = m.contention.Update(ctx, contention.RiskCoverageKey, value, rev)
	}
	if err != nil {
		// Another write came first: its question stands, and this root was
		// never announced.
		if derr := m.dropQuery(ctx, root.TraceID); derr != nil {
			return derr
		}
		if errors.Is(err, jetstream.ErrKeyExists) {
			return nil
		}
		return err
	}
	m.cov.renewed = time.Now()
	log.Printf("network_monitor: %d partitions without coverage since %s: asking the operator", len(r.Partitions), since.Format(time.RFC3339))
	return m.ask(ctx, head, r, rev)
}

// ask announces the attempt risk:coverage names on hitl_contact_operator, from
// the root the role opened for it, and on its first attempt broadcasts one
// notice on network_risk per partition the question adds; then it records in
// the key that the attempt went out (architecture §3.15.7, implementation
// §1.2.8).
func (m *monitor) ask(ctx context.Context, head *globalconfig.Record, r contention.Risk, rev uint64) error {
	q := m.st.queryOf(r.TaskID)
	if q == nil {
		return fmt.Errorf("the question %s has no root here", r.TaskID)
	}
	var policy string
	_ = json.Unmarshal(head.Values["budget_coverage_policy"], &policy)
	n, err := m.reannouncements(ctx, r.Since, r.Partitions)
	if err != nil {
		return err
	}
	details := map[string]any{
		"partitions": r.Partitions, "partitions_total": max(m.cov.total, 1),
		"oldest_lease_expiry": r.Since.Format(time.RFC3339Nano), "policy_in_effect": policy,
	}
	data := map[string]any{
		"topic": topicOperator, "requester_identity": m.id,
		"kind": kindCoverageLost, "scope": "network", "since": r.Since.Format(time.RFC3339Nano),
		"options": coverageOptions, "outcome_if_silent": decisionWait,
		"evidence": map[string]any{"reannouncements": n}, "details": details,
		"current_attempts": r.Attempts,
	}
	if r.PreviousAttempt != "" {
		data["previous_attempt"] = r.PreviousAttempt
	}
	if r.FinalRound {
		data["final_round"] = true
	}
	for k, v := range q.Root.Inherited() {
		data[k] = v
	}
	e, err := bus.NewEvent(bus.TypeAnnounced, m.id, r.TaskID, data)
	if err != nil {
		return err
	}
	e.ID = coverageEventID(r.TaskID, "announce")
	q.Root.Announce(e)
	// The role validates what it assembles (implementation §10.2).
	if err := e.ValidateTopic(); err != nil {
		return err
	}
	if err := bus.Publish(ctx, m.js, bus.SubjectAnnounced(topicOperator), e); err != nil {
		return err
	}
	if r.Attempts == 1 {
		for _, p := range r.Added {
			key := contention.CoverageKey(p)
			nd := map[string]any{
				"task_id": r.TaskID, "partition": p, "partitions_total": details["partitions_total"],
				"oldest_lease_expiry": details["oldest_lease_expiry"], "policy_in_effect": policy,
			}
			// A notice has network scope and belongs to no trace (architecture §3.15.7).
			ne, err := bus.NewEvent(bus.TypeNotice, m.id, key, map[string]any{"topic": topicNetworkRisk, "kind": kindCoverageLost, "details": nd})
			if err != nil {
				return err
			}
			ne.ID = coverageEventID(r.TaskID, "notice:"+key)
			if err := ne.ValidateTopic(); err != nil {
				return err
			}
			if err := bus.Publish(ctx, m.js, bus.SubjectNotice(topicNetworkRisk), ne); err != nil {
				return err
			}
		}
	}
	r.Announced = true
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil && !errors.Is(err, jetstream.ErrKeyExists) {
		return err
	}
	// A write that came first left the key as it was: the next read finds it
	// not announced and announces it again, which the stream deduplicates.
	m.cov.renewed = time.Now()
	return nil
}

// reannouncements counts the task.announced events stored since since whose
// source is not their requester—the Task Broker's re-announcements, since a
// task's first announcement is its requester's—and whose TraceID falls in
// partitions (architecture §3.15.7, implementation §1.2.7, §1.2.8). It reads
// them from the stream one by one, up to what was stored when it started.
func (m *monitor) reannouncements(ctx context.Context, since time.Time, partitions []contention.Range) (int, error) {
	const filter = "task.announced.>"
	until := time.Now()
	req := map[string]any{"start_time": since, "next_by_subj": filter}
	n := 0
	for {
		body, _ := json.Marshal(req)
		msg, err := m.nc.RequestWithContext(ctx, "$JS.API.STREAM.MSG.GET.task", body)
		if err != nil {
			return 0, err
		}
		var resp struct {
			Message *struct {
				Seq  uint64    `json:"seq"`
				Data []byte    `json:"data"`
				Time time.Time `json:"time"`
			} `json:"message"`
			Error *struct {
				Code        int    `json:"code"`
				Description string `json:"description"`
			} `json:"error"`
		}
		if err := json.Unmarshal(msg.Data, &resp); err != nil {
			return 0, err
		}
		switch {
		case resp.Error != nil && resp.Error.Code == 404:
			return n, nil
		case resp.Error != nil:
			return 0, fmt.Errorf("reading the announcements: %s", resp.Error.Description)
		case resp.Message == nil || resp.Message.Time.After(until):
			return n, nil
		}
		var e bus.Event
		var d struct {
			Requester string `json:"requester_identity"`
		}
		if json.Unmarshal(resp.Message.Data, &e) == nil && json.Unmarshal(e.Data, &d) == nil && e.Source != d.Requester {
			if trace := bus.TraceID(e.TraceParent); trace != "" {
				p := contention.Position(trace)
				for _, r := range partitions {
					if r.Contains(p) {
						n++
						break
					}
				}
			}
		}
		req = map[string]any{"seq": resp.Message.Seq + 1, "next_by_subj": filter}
	}
}

// queryOf is the root whose attempts include taskID.
func (s *state) queryOf(taskID string) *coverageQuery {
	for _, q := range s.queries {
		if slices.Contains(q.Attempts, taskID) {
			return q
		}
	}
	return nil
}

// coverageEvent reads what the task family brings about a coverage question: the
// award of an attempt, and its close, which stamps the answer or the silence in
// risk:coverage or opens the next attempt (architecture §3.5.2, §3.15.7). A
// close of an attempt that is not its root's last, or whose root already
// closed, was already applied.
func (m *monitor) coverageEvent(ctx context.Context, e *bus.Event, subject string) error {
	tokens := strings.Split(subject, ".")
	m.mu.Lock()
	defer m.mu.Unlock()
	switch {
	case e.Type == bus.TypeAssigned && len(tokens) == 3:
		q := m.st.queryOf(e.Subject)
		if q == nil || q.Assignees[e.Subject] == tokens[2] {
			return nil
		}
		c := q.clone()
		if c.Assignees == nil {
			c.Assignees = map[string]string{}
		}
		c.Assignees[e.Subject] = tokens[2]
		return m.putQuery(ctx, c)
	case (e.Type == bus.TypeCompleted || e.Type == bus.TypeFailed || e.Type == bus.TypeAborted) &&
		len(tokens) == 4 && tokens[2] == m.id && tokens[3] == topicOperator:
	default:
		return nil
	}
	q := m.st.queryOf(e.Subject)
	if q == nil || q.Closed || q.last() != e.Subject {
		return nil
	}
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	r, rev, err := contention.ReadRisk(ctx, m.contention)
	if err != nil {
		return err
	}
	// An answer whose TaskID the key does not name is discarded (architecture
	// §3.15.2), and so is its root's lineage.
	if r != nil && r.TaskID == e.Subject {
		switch e.Type {
		case bus.TypeCompleted:
			if q.Assignees[e.Subject] != e.Source {
				log.Printf("network_monitor: %s on %s comes from %s, which holds no award of it: discarded", e.Type, e.Subject, e.Source)
				return nil
			}
			var d struct {
				Decision string `json:"decision"`
			}
			_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
			decision := d.Decision
			// A decision outside the options is silence (architecture §3.5.2).
			if !slices.Contains(coverageOptions, decision) {
				decision = decisionWait
			}
			if err := m.stamp(ctx, *r, rev, decision); err != nil {
				return err
			}
		case bus.TypeFailed:
			if r.FinalRound {
				log.Printf("network_monitor: the coverage question %s closed its final round without an answer: wait", e.Subject)
				if err := m.stamp(ctx, *r, rev, decisionWait); err != nil {
					return err
				}
				break
			}
			var d struct {
				Vacant bool `json:"vacant"`
			}
			_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
			next := contention.Risk{
				TaskID: coverageEventID(e.Subject, "reopen"), Attempts: r.Attempts + 1, PreviousAttempt: e.Subject,
				// The Spawner's close of a vacant round after round 1 ends the
				// ordinary rounds (architecture §3.5.2, §3.13.2).
				FinalRound: d.Vacant && r.Attempts > 1,
				Since:      r.Since, Partitions: r.Partitions, Added: r.Added,
			}
			c := q.clone()
			c.Attempts = append(c.Attempts, next.TaskID)
			if err := m.putQuery(ctx, c); err != nil {
				return err
			}
			value, _ := json.Marshal(next)
			rev, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev)
			if err != nil {
				return err
			}
			return m.ask(ctx, m.head, next, rev)
		}
	}
	c := q.clone()
	c.Closed = true
	return m.putQuery(ctx, c)
}

// stamp writes the decision in risk:coverage: from then on, a partition the key
// names is not asked about again while the key lives (implementation §1.2.8).
// With run_uncontained, that is all the role does (architecture §3.15.7).
func (m *monitor) stamp(ctx context.Context, r contention.Risk, rev uint64, decision string) error {
	r.Decision = decision
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil {
		return err
	}
	log.Printf("network_monitor: the coverage question %s closed with %s", r.TaskID, decision)
	return nil
}

// settleCoverage closes the root of every coverage question whose last attempt
// closed (architecture §3.5.1).
func (m *monitor) settleCoverage(ctx context.Context) error {
	for id, q := range m.st.queries {
		if !q.Closed {
			continue
		}
		if err := q.Root.Close(ctx, m.js, m.id); err != nil {
			return err
		}
		if err := m.dropQuery(ctx, id); err != nil {
			return err
		}
	}
	return nil
}

func (m *monitor) putQuery(ctx context.Context, q *coverageQuery) error {
	if err := m.put(ctx, keyCoverage+q.Root.TraceID, q); err != nil {
		return err
	}
	m.st.queries[q.Root.TraceID] = q
	return nil
}

func (m *monitor) dropQuery(ctx context.Context, traceID string) error {
	dctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if err := m.kv.Delete(dctx, keyCoverage+traceID); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	delete(m.st.queries, traceID)
	return nil
}

func (q *coverageQuery) clone() *coverageQuery {
	c := *q
	c.Attempts = slices.Clone(q.Attempts)
	if q.Assignees != nil {
		c.Assignees = make(map[string]string, len(q.Assignees))
		for k, v := range q.Assignees {
			c.Assignees[k] = v
		}
	}
	return &c
}
