package networkmonitor

import (
	"context"
	"encoding/json"
	"errors"
	"log"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/nats-io/nats.go/jetstream"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/claim"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/globalconfig"
	"zobik.org/zobik/internal/role"
	"zobik.org/zobik/internal/signing"
)

// The query the role opens when the ring loses its coverage and its notice
// (architecture §3.15.7).
const (
	topicOperator       = signing.HITLPrefix + "operator"
	topicNetworkRisk    = "network_risk"
	kindCoverageLost    = "budget_coverage_lost"
	decisionWait        = "wait"
	decisionUncontained = "run_uncontained"
)

var coverageOptions = []string{decisionWait, decisionUncontained}

// minCycle is the shortest wait between two reads of the coverage.
const minCycle = 100 * time.Millisecond

// A close of a coverage question is retried for coverageRetryFor, each try
// within coverageTry from when it holds the coverage's lock, before it is let
// go and the question asked again.
const (
	coverageRetryFor = 20 * time.Second
	coverageTry      = 5 * time.Second
)

// keyCoverage prefixes the key of each root the role opened for a coverage
// question, by its TraceID (implementation §1.2.8).
const keyCoverage = "coverage_query."

// permanent is an error that retrying does not clear: a value that does not
// decode, or a payload its schema rejects.
type permanent struct{ error }

func (p permanent) Unwrap() error { return p.error }

// maxReannouncements bounds the re-announcements the role keeps for the
// evidence: past it, the oldest go, and the count is a floor.
const maxReannouncements = 100_000

// coverageQuery is a root the role opened for a coverage question: the attempts
// of the question, in order, and the identity each was awarded to. Announced
// says that an attempt of the root may have gone out, and LastOut that its last
// one may have: an attempt that did not go out receives no close. Closed is its
// last attempt's close with no attempt after it: what is left is closing the
// root.
type coverageQuery struct {
	Root      claim.Root        `json:"root"`
	Attempts  []string          `json:"attempts"`
	Assignees map[string]string `json:"assignees,omitempty"`
	Announced bool              `json:"announced,omitempty"`
	LastOut   bool              `json:"last_out,omitempty"`
	Closed    bool              `json:"closed,omitempty"`
}

func (q *coverageQuery) last() string { return q.Attempts[len(q.Attempts)-1] }

// coverage is what the role keeps in memory of the leases between two reads
// (implementation §1.2.8).
type coverage struct {
	// seen is the last value read of each live lease, by its key.
	seen map[string]contention.Lease
	// first is the first read that found the ring without coverage, and
	// expiry when its coverage counts as lost; both are zero while it is
	// covered.
	first, expiry time.Time
	// total is partitions_total as of the last read.
	total int
	// renewed is the last write of risk:coverage.
	renewed time.Time
	// interval is the wait until the next read: a third of the key's lifetime
	// when that is shorter than the cycle (implementation §1.2.8).
	interval time.Duration
}

// reannounced are the re-announcements the role observed, in the order the
// stream stored them, and seq the last one's sequence.
type reannounced struct {
	mu   sync.Mutex
	list []reannouncement
	seq  uint64
}

// reannouncement is a re-announcement the role observed: when the stream
// stored it and its trace's place on the ring.
type reannouncement struct {
	stored   time.Time
	position uint64
}

// coverageEventID derives the id of an event the role publishes for a question
// attempt, so publishing it again after a failure is deduplicated by the stream.
func coverageEventID(taskID, what string) string {
	return uuid.NewSHA1(uuid.NameSpaceURL, []byte("zobik:network_monitor:"+what+":"+taskID)).String()
}

// coverageLoop is the coverage's cycle: each second it reads the head and
// watches the leases, and closes the roots of the questions that closed.
func (m *monitor) coverageLoop(ctx context.Context, l *role.Loop) {
	t := time.NewTimer(cycle)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			l.Mark()
			if err := m.coverageTick(ctx); err != nil {
				log.Printf("network_monitor: coverage: %v", err)
			}
			m.cmu.Lock()
			next := m.cov.interval
			m.cmu.Unlock()
			if next <= 0 {
				next = cycle
			}
			t.Reset(next)
		}
	}
}

func (m *monitor) coverageTick(ctx context.Context) error {
	ctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	head, _, err := globalconfig.Head(ctx, m.js)
	if err != nil {
		return err
	}
	m.cmu.Lock()
	defer m.cmu.Unlock()
	m.head = head
	// The roots of closed questions close even in a cycle that failed.
	werr := m.watchCoverage(ctx, head)
	return errors.Join(werr, m.settleCoverage(ctx))
}

// watchCoverage reads the coverage leases and keeps risk:coverage with the
// question about the ring without coverage: it opens the question when the
// coverage counts as lost, renews the key while the ring stays without it and
// deletes it once the ring is covered (architecture §3.15.7, implementation
// §1.2.8).
func (m *monitor) watchCoverage(ctx context.Context, head *globalconfig.Record) error {
	ttl := head.Duration("coverage_lease_ttl")
	leases, err := contention.ListLeases(ctx, m.contention)
	if err != nil {
		return err
	}
	// With its monotonic reading: the cycle's durations are measured by this
	// instance's clock, which a step of the wall clock does not move.
	now := time.Now()
	gaps := m.cov.read(leases, now, ttl)
	r, rev, err := contention.ReadRisk(ctx, m.contention)
	if err != nil && rev != 0 {
		// A value that does not decode holds no question: it goes, and the
		// next read finds the key absent.
		log.Printf("network_monitor: %v: deleted", err)
		if err := m.contention.Delete(ctx, contention.RiskCoverageKey, jetstream.LastRevision(rev)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		return nil
	}
	if err != nil {
		return err
	}
	// The key lives the bucket's lifetime, which the Tracing Collector sets
	// (implementation §1.2.10): the renewal follows the shorter of the two,
	// and the cycle is never longer than a third of it.
	every := ttl
	if st, err := m.contention.Status(ctx); err == nil && st.TTL() > 0 && st.TTL() < every {
		every = st.TTL()
	}
	m.cov.interval = min(cycle, max(every/3, minCycle))
	since := m.cov.expiry
	if r != nil {
		since = r.Since
	}
	m.reann.trim(now, ttl, since)
	// A close the role may have missed: the roots the key does not name close,
	// and the open question is asked again.
	reask := m.reask.Swap(false)
	if err := m.sweep(ctx, r, reask); err != nil {
		m.reask.Store(reask)
		return err
	}
	switch {
	case len(gaps) == 0:
		if r == nil {
			return nil
		}
		log.Printf("network_monitor: the ring is covered again")
		if err := m.contention.Delete(ctx, contention.RiskCoverageKey, jetstream.LastRevision(rev)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		return nil
	case r == nil && !m.cov.expiry.IsZero():
		return m.openQuestion(ctx, head, gaps, m.cov.expiry, 0)
	case r == nil:
		return nil
	case reask && r.Decision == "":
		if err := m.reaskQuestion(ctx, head, r, rev, gaps); err != nil {
			m.reask.Store(true)
			return err
		}
		return nil
	case !r.Announced && r.Decision == "":
		return m.ask(ctx, head, *r, rev)
	}
	// The renewal is due at a third of the lifetime, and lands before the
	// next cycle passes it.
	if now.Sub(m.cov.renewed)+m.cov.interval < every/3 {
		return nil
	}
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil {
		// A write that came first is read on the next cycle.
		return err
	}
	m.cov.renewed = now
	return nil
}

// reaskQuestion replaces an open question whose close the role may have
// missed: it closes the question's root and, over the revision read, writes a
// new question about the same loss, with the same since. An answer to the old
// question finds another key and is discarded (implementation §1.2.8).
func (m *monitor) reaskQuestion(ctx context.Context, head *globalconfig.Record, r *contention.Risk, rev uint64, gaps []contention.Range) error {
	log.Printf("network_monitor: the close of the coverage question %s may have been missed: asking again", r.TaskID)
	if q := m.queryOf(r.TaskID); q != nil {
		if err := m.endQuery(ctx, q); err != nil {
			return err
		}
	}
	return m.openQuestion(ctx, head, gaps, r.Since, rev)
}

// sweep ends the roots whose last attempt did not go out and that the key no
// longer names, because nothing will close that attempt (architecture §3.5.1).
// With missed, the close of any attempt may have been missed, and it ends every
// root the key does not name.
func (m *monitor) sweep(ctx context.Context, r *contention.Risk, missed bool) error {
	for _, q := range m.queries {
		if q.Closed || (q.LastOut && !missed) || (r != nil && r.TaskID == q.last()) {
			continue
		}
		if err := m.endQuery(ctx, q); err != nil {
			return err
		}
	}
	return nil
}

// endQuery ends a root nothing will close: one that announced nothing is
// dropped, and one that may have is closed.
func (m *monitor) endQuery(ctx context.Context, q *coverageQuery) error {
	if !q.Announced {
		return m.dropQuery(ctx, q.Root.TraceID)
	}
	if q.Closed {
		return nil
	}
	c := q.clone()
	c.Closed = true
	return m.putQuery(ctx, c)
}

// read brings the memory of the leases up to date and returns the stretches
// of the ring outside every live lease. The ring's coverage counts as lost at
// once if the role saw a lease disappear, with that lease's last write plus
// ttl as its expiry, never later than the read; otherwise once the ring stays
// without coverage for ttl from the first read that found it so, which is its
// expiry (implementation §1.2.8).
func (c *coverage) read(leases []contention.Lease, now time.Time, ttl time.Duration) []contention.Range {
	live := map[string]contention.Lease{}
	ranges := make([]contention.Range, 0, len(leases))
	for _, l := range leases {
		live[l.Key] = l
		ranges = append(ranges, l.Range)
	}
	gaps := contention.Uncovered(ranges)
	c.total = len(leases) + len(gaps)
	if len(gaps) == 0 {
		c.seen, c.first, c.expiry = live, time.Time{}, time.Time{}
		return nil
	}
	if c.first.IsZero() {
		c.first = now
	}
	for k, l := range c.seen {
		if _, ok := live[k]; ok {
			continue
		}
		// The lifetime the lease had may be shorter than the current one.
		x := l.Written.Add(ttl)
		if x.After(now) {
			x = now
		}
		if c.expiry.IsZero() || x.Before(c.expiry) {
			c.expiry = x
		}
	}
	if c.expiry.IsZero() && now.Sub(c.first) >= ttl {
		c.expiry = c.first
	}
	c.seen = live
	return gaps
}

// observe keeps a re-announcement for the evidence: a task.announced whose
// source is not its requester, because a task's first announcement is its
// requester's and the Task Broker publishes the rest (implementation §1.2.7,
// §1.2.8). An event read again is not kept twice.
func (c *reannounced) observe(seq uint64, stored time.Time, e *bus.Event) {
	if e == nil || e.Type != bus.TypeAnnounced {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if seq <= c.seq {
		return
	}
	c.seq = seq
	var d struct {
		Requester string `json:"requester_identity"`
	}
	trace := bus.TraceID(e.TraceParent)
	if json.Unmarshal(e.Data, &d) != nil || e.Source == d.Requester || trace == "" {
		return
	}
	c.list = append(c.list, reannouncement{stored: stored, position: contention.Position(trace)})
	if over := len(c.list) - maxReannouncements; over > 0 {
		c.list = slices.Delete(c.list, 0, over)
	}
}

// trim keeps the re-announcements a question can still count: those of the
// last two lifetimes, where the expiry of a lease that has just disappeared
// falls, and those since since, the open question's or the one about to open.
func (c *reannounced) trim(now time.Time, ttl time.Duration, since time.Time) {
	from := now.Add(-2 * ttl)
	if !since.IsZero() && since.Before(from) {
		from = since
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	i, _ := slices.BinarySearchFunc(c.list, from, func(x reannouncement, t time.Time) int { return x.stored.Compare(t) })
	c.list = slices.Delete(c.list, 0, i)
}

// count is the re-announcements stored since since whose trace falls in
// partitions (architecture §3.15.7).
func (c *reannounced) count(since time.Time, partitions []contention.Range) int {
	c.mu.Lock()
	defer c.mu.Unlock()
	n := 0
	for _, x := range c.list {
		if x.stored.Before(since) {
			continue
		}
		for _, p := range partitions {
			if p.Contains(x.position) {
				n++
				break
			}
		}
	}
	return n
}

// openQuestion opens a question about partitions, without coverage since
// since: the root's key first, then risk:coverage, write-if-absent with rev 0
// or over the revision read, and then the announcement (architecture §3.15.2,
// implementation §1.2.8).
func (m *monitor) openQuestion(ctx context.Context, head *globalconfig.Record, partitions []contention.Range, since time.Time, rev uint64) error {
	q := &coverageQuery{Root: claim.OpenRoot(head.ConfigVersion, topicOperator), Attempts: []string{uuid.NewString()}}
	if err := m.putQuery(ctx, q); err != nil {
		return err
	}
	r := contention.Risk{TaskID: q.last(), Attempts: 1, Since: since, Partitions: slices.Clone(partitions)}
	value, _ := json.Marshal(r)
	var err error
	if rev == 0 {
		rev, err = m.contention.Create(ctx, contention.RiskCoverageKey, value)
	} else {
		rev, err = m.contention.Update(ctx, contention.RiskCoverageKey, value, rev)
	}
	switch {
	case errors.Is(err, jetstream.ErrKeyExists):
		// Another write came first: its question stands, and this root was
		// never announced.
		return m.dropQuery(ctx, q.Root.TraceID)
	case err != nil:
		// The write may have landed: the next read finds the key and asks
		// from this root, or finds another and the sweep drops it.
		return err
	}
	m.cov.renewed = time.Now()
	log.Printf("network_monitor: the ring is without coverage since %s: asking the operator", since.Format(time.RFC3339))
	return m.ask(ctx, head, r, rev)
}

// ask announces the attempt risk:coverage names on hitl_contact_operator, from
// the root the role opened for it, with its first attempt broadcasting before
// it one notice on network_risk per partition; then it records in the key that
// the attempt went out (architecture §3.15.7, implementation §1.2.8). A
// question whose root the role lost gets a new root.
func (m *monitor) ask(ctx context.Context, head *globalconfig.Record, r contention.Risk, rev uint64) error {
	q := m.queryOf(r.TaskID)
	switch {
	case q != nil:
	case r.PreviousAttempt != "" && m.queryOf(r.PreviousAttempt) != nil:
		// A next attempt written before its root learned of it hangs from the
		// root of the attempt it reopens.
		q = m.queryOf(r.PreviousAttempt).clone()
		q.Attempts, q.LastOut = append(q.Attempts, r.TaskID), false
		if err := m.putQuery(ctx, q); err != nil {
			return err
		}
	default:
		q = &coverageQuery{Root: claim.OpenRoot(head.ConfigVersion, topicOperator), Attempts: []string{r.TaskID}}
		if err := m.putQuery(ctx, q); err != nil {
			return err
		}
	}
	var policy string
	_ = json.Unmarshal(head.Values["budget_coverage_policy"], &policy)
	details := map[string]any{
		"partitions": r.Partitions, "partitions_total": max(m.cov.total, 1),
		"oldest_lease_expiry": r.Since.Format(time.RFC3339Nano), "policy_in_effect": policy,
	}
	data := map[string]any{
		"topic": topicOperator, "requester_identity": m.id,
		"kind": kindCoverageLost, "scope": "network", "since": r.Since.Format(time.RFC3339Nano),
		"options": coverageOptions, "outcome_if_silent": decisionWait,
		"evidence": map[string]any{"reannouncements": m.reann.count(r.Since, r.Partitions)}, "details": details,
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
		return permanent{err}
	}
	e.ID = coverageEventID(r.TaskID, "announce")
	q.Root.Announce(e)
	// The role validates what it assembles (implementation §10.2).
	if err := e.ValidateTopic(); err != nil {
		return permanent{err}
	}
	// The notices go before the announcement: no close of the question can
	// come before them.
	if r.Attempts == 1 {
		for _, p := range r.Partitions {
			if err := m.notify(ctx, r.TaskID, p, map[string]any{
				"task_id": r.TaskID, "partition": p, "partitions_total": details["partitions_total"],
				"oldest_lease_expiry": details["oldest_lease_expiry"], "policy_in_effect": policy,
			}, "notice"); err != nil {
				return err
			}
		}
	}
	// The root records the attempt as gone out before it may go: a root
	// whose announcement may have gone out is closed, never dropped.
	if !q.Announced || !q.LastOut {
		c := q.clone()
		c.Announced, c.LastOut = true, true
		if err := m.putQuery(ctx, c); err != nil {
			return err
		}
	}
	if err := bus.Publish(ctx, m.js, bus.SubjectAnnounced(topicOperator), e); err != nil {
		return err
	}
	r.Announced = true
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil {
		// The next read finds the key not announced and announces it again,
		// which the stream deduplicates.
		return err
	}
	m.cov.renewed = time.Now()
	return nil
}

// notify broadcasts a notice on network_risk about a partition, whose subject
// is the partition's lease key; it has network scope and belongs to no trace
// (architecture §3.15.7). Its id derives from the attempt and what, so a
// notice published again is deduplicated.
func (m *monitor) notify(ctx context.Context, taskID string, p contention.Range, details map[string]any, what string) error {
	key := contention.CoverageKey(p)
	ne, err := bus.NewEvent(bus.TypeNotice, m.id, key, map[string]any{"topic": topicNetworkRisk, "kind": kindCoverageLost, "details": details})
	if err != nil {
		return permanent{err}
	}
	ne.ID = coverageEventID(taskID, what+":"+key)
	if err := ne.ValidateTopic(); err != nil {
		return permanent{err}
	}
	return bus.Publish(ctx, m.js, bus.SubjectNotice(topicNetworkRisk), ne)
}

// reaskUnawarded asks the question again when a close is discarded for an
// attempt whose award the role never recorded: that award may be one it has
// not applied yet, and the close the real one (implementation §6, The root and
// the split Operator Channel).
func (m *monitor) reaskUnawarded(q *coverageQuery, taskID string) {
	if q.Assignees[taskID] == "" {
		m.reask.Store(true)
	}
}

// queryOf is the root whose attempts include taskID. The caller holds cmu.
func (m *monitor) queryOf(taskID string) *coverageQuery {
	for _, q := range m.queries {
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
// closed, was already applied. A task.aborted is no answer: like the silence
// of the final round, it is wait (architecture §3.15.7).
func (m *monitor) coverageEvent(ctx context.Context, e *bus.Event, subject string) error {
	tokens := strings.Split(subject, ".")
	var d struct {
		Topic string `json:"topic"`
	}
	_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
	awarded := e.Type == bus.TypeAssigned && len(tokens) == 3 && d.Topic == topicOperator
	closed := (e.Type == bus.TypeCompleted || e.Type == bus.TypeFailed || e.Type == bus.TypeAborted) &&
		len(tokens) == 4 && tokens[2] == m.id && tokens[3] == topicOperator
	if !awarded && !closed {
		return nil
	}
	m.cmu.Lock()
	defer m.cmu.Unlock()
	// The try's time counts from the lock: the wait for a coverage cycle is
	// not the bucket's.
	ctx, cancel := context.WithTimeout(ctx, coverageTry)
	defer cancel()
	if awarded {
		q := m.queryOf(e.Subject)
		if q == nil || q.Assignees[e.Subject] == tokens[2] {
			return nil
		}
		c := q.clone()
		if c.Assignees == nil {
			c.Assignees = map[string]string{}
		}
		c.Assignees[e.Subject] = tokens[2]
		return m.putQuery(ctx, c)
	}
	q := m.queryOf(e.Subject)
	if q == nil || q.Closed || q.last() != e.Subject {
		return nil
	}
	r, rev, err := contention.ReadRisk(ctx, m.contention)
	var syntax *json.SyntaxError
	var typ *json.UnmarshalTypeError
	if errors.As(err, &syntax) || errors.As(err, &typ) {
		return permanent{err}
	}
	if err != nil {
		return err
	}
	// The next attempt was written before the root learned of it: the close
	// was already applied, and what is left is the root and the announcement.
	if r != nil && r.PreviousAttempt == e.Subject && !slices.Contains(q.Attempts, r.TaskID) {
		return m.nextAttempt(ctx, q, *r, rev)
	}
	// An answer whose TaskID the key does not name is discarded (architecture
	// §3.15.2), and so is its root's lineage.
	if r != nil && r.TaskID == e.Subject {
		switch e.Type {
		case bus.TypeCompleted:
			if q.Assignees[e.Subject] != e.Source {
				log.Printf("network_monitor: %s on %s comes from %s, which holds no award of it: discarded", e.Type, e.Subject, e.Source)
				m.reaskUnawarded(q, e.Subject)
				return nil
			}
			var d struct {
				Decision string `json:"decision"`
			}
			_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
			// A decision outside the options is silence (architecture §3.5.2).
			if !slices.Contains(coverageOptions, d.Decision) {
				if err := m.silence(ctx, *r, rev); err != nil {
					return err
				}
				break
			}
			if err := m.stamp(ctx, *r, rev, d.Decision); err != nil {
				return err
			}
		case bus.TypeAborted:
			log.Printf("network_monitor: the coverage question %s was aborted: wait", e.Subject)
			if err := m.silence(ctx, *r, rev); err != nil {
				return err
			}
		case bus.TypeFailed:
			// The awarded channel closes a round it did not answer, and the
			// Spawner one with no proposal, also one whose award lapsed
			// (implementation §6, The root and the split Operator Channel).
			if !m.isSpawner(e.Source) && q.Assignees[e.Subject] != e.Source {
				log.Printf("network_monitor: %s on %s comes from %s, neither its award nor the Spawner: discarded", e.Type, e.Subject, e.Source)
				m.reaskUnawarded(q, e.Subject)
				return nil
			}
			if r.FinalRound {
				log.Printf("network_monitor: the coverage question %s closed its final round without an answer: wait", e.Subject)
				if err := m.silence(ctx, *r, rev); err != nil {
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
				FinalRound: d.Vacant && m.isSpawner(e.Source) && r.Attempts > 1,
				Since:      r.Since, Partitions: r.Partitions,
			}
			// The key first: the root learns of the attempt from it if the
			// event comes again (above).
			value, _ := json.Marshal(next)
			rev, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev)
			if err != nil {
				return err
			}
			// Once the key names the attempt, the close is applied: an
			// announcement that fails is made by the next cycle, which finds
			// the key not announced.
			if err := m.nextAttempt(ctx, q, next, rev); err != nil {
				log.Printf("network_monitor: announcing the coverage question %s: %v", next.TaskID, err)
			}
			return nil
		}
	}
	c := q.clone()
	c.Closed = true
	return m.putQuery(ctx, c)
}

// nextAttempt adds to the root the attempt the key names and announces it.
func (m *monitor) nextAttempt(ctx context.Context, q *coverageQuery, r contention.Risk, rev uint64) error {
	c := q.clone()
	c.Attempts, c.LastOut = append(c.Attempts, r.TaskID), r.Announced
	if err := m.putQuery(ctx, c); err != nil {
		return err
	}
	if r.Announced {
		return nil
	}
	return m.ask(ctx, m.head, r, rev)
}

// stamp writes the decision in risk:coverage: from then on, the role does not
// ask again while the key lives (implementation §1.2.8). With run_uncontained,
// that is all the role does (architecture §3.15.7).
func (m *monitor) stamp(ctx context.Context, r contention.Risk, rev uint64, decision string) error {
	// A question with a close went out.
	r.Decision, r.Announced = decision, true
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil {
		return err
	}
	log.Printf("network_monitor: the coverage question %s closed with %s", r.TaskID, decision)
	return nil
}

// silence stamps wait on a question that got no human answer and broadcasts
// it: one notice on network_risk per partition it asked about, with the
// outcome, before the stamp, so an event applied again publishes them again
// and the stream deduplicates them (architecture §3.15.7).
func (m *monitor) silence(ctx context.Context, r contention.Risk, rev uint64) error {
	for _, p := range r.Partitions {
		if err := m.notify(ctx, r.TaskID, p, map[string]any{"task_id": r.TaskID, "partition": p, "outcome": decisionWait}, "silence"); err != nil {
			return err
		}
	}
	return m.stamp(ctx, r, rev, decisionWait)
}

// settleCoverage closes the root of every coverage question whose last attempt
// closed (architecture §3.5.1).
func (m *monitor) settleCoverage(ctx context.Context) error {
	for id, q := range m.queries {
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
	m.queries[q.Root.TraceID] = q
	return nil
}

func (m *monitor) dropQuery(ctx context.Context, traceID string) error {
	dctx, cancel := context.WithTimeout(ctx, opTimeout)
	defer cancel()
	if err := m.kv.Delete(dctx, keyCoverage+traceID); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
		return err
	}
	delete(m.queries, traceID)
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
