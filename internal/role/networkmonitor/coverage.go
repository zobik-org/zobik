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
// is some attempt gone out, and LastOut the last one: an attempt that did not
// go out receives no close. Closed is its last attempt's close with no attempt
// after it: what is left is closing the root.
type coverageQuery struct {
	// Owner is the instance that opened the root, the only one that touches
	// it in the bucket the instances share.
	Owner     string            `json:"owner"`
	Root      claim.Root        `json:"root"`
	Attempts  []string          `json:"attempts"`
	Assignees map[string]string `json:"assignees,omitempty"`
	// Announced says that an attempt of the root may have gone out, and
	// LastOut that its last one may have.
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
	// stretches are the parts without coverage of the last read.
	stretches []stretch
	// total is partitions_total as of the last read.
	total int
	// renewed is the last write of risk:coverage.
	renewed time.Time
	// seenRev is the revision of risk:coverage this instance last read, and
	// seenAt when it first read it, by its own clock.
	seenRev uint64
	seenAt  time.Time
	// interval is the wait until the next read: a sixth of the key's lifetime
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

// stretch is a part of the ring without coverage: when it was first seen so,
// and its expiry once it counts as without coverage.
type stretch struct {
	contention.Range
	first, expiry time.Time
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
	// With its monotonic reading: the cycle's durations are measured by this
	// instance's clock, which a step of the wall clock does not move.
	now := time.Now()
	lost, gaps := m.cov.read(leases, now, ttl)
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
	// and the cycle is never longer than a sixth of it, so a renewal due at a
	// third lands before half of it, well before the two thirds after which
	// another instance takes the question over.
	every := ttl
	if st, err := m.contention.Status(ctx); err == nil && st.TTL() > 0 && st.TTL() < every {
		every = st.TTL()
	}
	m.cov.interval = min(cycle, max(every/6, minCycle))
	// The evidence is kept back to the since of the question read, or of the
	// one these parts would open.
	since := time.Time{}
	if r != nil {
		since = r.Since
	}
	for _, p := range lost {
		if since.IsZero() || p.expiry.Before(since) {
			since = p.expiry
		}
	}
	m.reann.trim(now, ttl, since)
	// A close the role may have missed: the roots the key does not name close,
	// and the open question it opened is asked again.
	reask := m.reask.Swap(false)
	if err := m.sweep(ctx, r, reask); err != nil {
		m.reask.Store(reask)
		return err
	}
	if reask && r != nil && r.Decision == "" && r.Requester == m.id {
		if err := m.reaskQuestion(ctx, head, r, rev, lost, gaps); err != nil {
			m.reask.Store(true)
			return err
		}
		return nil
	}
	switch {
	case len(gaps) == 0:
		if r == nil {
			return nil
		}
		log.Printf("network_monitor: the ring is covered again")
		// Over the revision read: a question written since is read next cycle.
		if err := m.contention.Delete(ctx, contention.RiskCoverageKey, jetstream.LastRevision(rev)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		return nil
	case r == nil && len(lost) > 0:
		return m.openQuestion(ctx, head, nil, nil, lost, 0)
	case r == nil:
		return nil
	}
	// What a lost part holds outside the key's partitions is a partition the
	// key does not name.
	named := slices.Concat(r.Partitions, r.Uncontained)
	var added []stretch
	for _, g := range lost {
		for _, part := range g.Minus(named) {
			added = append(added, stretch{Range: part, expiry: g.expiry})
		}
	}
	if len(added) > 0 {
		// With run_uncontained the operator is not interrupted again about
		// the partitions it settled (architecture §3.15.7): the new question
		// carries them apart.
		previous, uncontained := still(r, gaps, lost), r.Uncontained
		if r.Decision == decisionUncontained {
			previous, uncontained = nil, named
		}
		previous, carried := unannounced(r, previous)
		return m.openQuestion(ctx, head, previous, uncontained, slices.Concat(added, carried), rev)
	}
	// The write is the election: only the instance that opened the question
	// asks it (architecture §3.15.7).
	if !r.Announced && r.Decision == "" && r.Requester == m.id {
		return m.ask(ctx, head, *r, rev)
	}
	// Only the instance that opened an open question can carry it on, and it
	// rewrites the key every third of its lifetime: a key this instance sees
	// unchanged for two thirds, by its own clock, is gone with it, and it asks
	// again.
	if r.Requester != m.id && r.Decision == "" {
		if m.cov.seenRev != rev {
			m.cov.seenRev, m.cov.seenAt = rev, now
			return nil
		}
		if now.Sub(m.cov.seenAt) < every*2/3 {
			return nil
		}
		return m.reaskQuestion(ctx, head, r, rev, lost, gaps)
	}
	if now.Sub(m.cov.renewed) < every/3 {
		return nil
	}
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); errors.Is(err, jetstream.ErrKeyExists) {
		// A write that came first renewed it, and is read on the next cycle.
		return nil
	} else if err != nil {
		return err
	}
	m.cov.renewed = now
	return nil
}

// reaskQuestion replaces an open question nobody will carry on: its close
// may have been missed, or the instance that opened it is gone. Over the
// revision read, the key gets a new question over what its partitions still
// hold without coverage and the lost parts, outside the partitions settled
// with run_uncontained, which it keeps apart; with nothing left to ask it
// keeps only those, stamped, or goes. An answer to the old question finds
// another key and is discarded (implementation §1.2.8).
func (m *monitor) reaskQuestion(ctx context.Context, head *globalconfig.Record, r *contention.Risk, rev uint64, lost []stretch, gaps []contention.Range) error {
	log.Printf("network_monitor: the coverage question %s is carried on by nobody: asking again", r.TaskID)
	// A root that announced nothing is dropped, as in the sweep.
	if q := m.queryOf(r.TaskID); q != nil && !q.Announced {
		if err := m.dropQuery(ctx, q.Root.TraceID); err != nil {
			return err
		}
	} else if q != nil && !q.Closed {
		c := q.clone()
		c.Closed = true
		if err := m.putQuery(ctx, c); err != nil {
			return err
		}
	}
	// Their notices went out with the question, if it did.
	previous, carried := unannounced(r, still(r, gaps, lost))
	held := slices.Concat(r.Uncontained, r.Partitions)
	var added []stretch
	for _, p := range lost {
		for _, part := range p.Minus(held) {
			added = append(added, stretch{Range: part, expiry: p.expiry})
		}
	}
	added = append(added, carried...)
	if len(previous) > 0 || len(added) > 0 {
		return m.openQuestion(ctx, head, previous, r.Uncontained, added, rev)
	}
	if len(r.Uncontained) == 0 {
		if err := m.contention.Delete(ctx, contention.RiskCoverageKey, jetstream.LastRevision(rev)); err != nil && !errors.Is(err, jetstream.ErrKeyNotFound) {
			return err
		}
		return nil
	}
	settled := contention.Risk{Requester: m.id, Announced: true, Notified: true, Since: r.Since, Decision: decisionUncontained, Uncontained: r.Uncontained}
	value, _ := json.Marshal(settled)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil && !errors.Is(err, jetstream.ErrKeyExists) {
		return err
	}
	return nil
}

// still is what the partitions of the key still hold without coverage, outside
// those settled with run_uncontained: a part keeps the expiry of the lost part
// it falls in, or the question's since for a memory of the leases that has
// just started (implementation §1.2.8).
func still(r *contention.Risk, gaps []contention.Range, lost []stretch) []stretch {
	var out []stretch
	for _, p := range r.Partitions {
		for _, g := range gaps {
			for _, w := range p.Within(g) {
				for _, part := range w.Minus(r.Uncontained) {
					rest := []contention.Range{part}
					for _, l := range lost {
						var next []contention.Range
						for _, x := range rest {
							for _, in := range x.Within(l.Range) {
								out = append(out, stretch{Range: in, expiry: l.expiry})
							}
							next = append(next, x.Minus([]contention.Range{l.Range})...)
						}
						rest = next
					}
					for _, x := range rest {
						out = append(out, stretch{Range: x, expiry: r.Since})
					}
				}
			}
		}
	}
	return out
}

// unannounced splits the parts a key still holds: those whose notices did not go
// out are carried as added, so the new question broadcasts them
// (implementation §1.2.8).
func unannounced(r *contention.Risk, parts []stretch) (previous, carried []stretch) {
	if r.Notified {
		return parts, nil
	}
	for _, p := range parts {
		for _, in := range r.Added {
			for _, x := range p.Within(in) {
				carried = append(carried, stretch{Range: x, expiry: p.expiry})
			}
		}
		for _, x := range p.Minus(r.Added) {
			previous = append(previous, stretch{Range: x, expiry: p.expiry})
		}
	}
	return previous, carried
}

// sweep ends the roots whose last attempt did not go out and that the key no
// longer names, because nothing will close that attempt: one that announced
// nothing is dropped, and one that did is closed (architecture §3.5.1). With
// missed, the close of any attempt may have been missed, and it ends every
// root the key does not name.
func (m *monitor) sweep(ctx context.Context, r *contention.Risk, missed bool) error {
	for id, q := range m.queries {
		if q.Closed || (q.LastOut && !missed) || (r != nil && r.TaskID == q.last()) {
			continue
		}
		if !q.Announced {
			if err := m.dropQuery(ctx, id); err != nil {
				return err
			}
			continue
		}
		c := q.clone()
		c.Closed = true
		if err := m.putQuery(ctx, c); err != nil {
			return err
		}
	}
	return nil
}

// read brings the memory of the leases up to date and returns the parts of
// the ring that count as without coverage, each with its expiry, and every
// stretch outside a live range. What a lease the role saw disappear held
// counts at once, with that lease's last write plus ttl as its expiry; a part
// the role did not see covered counts once it stays uncovered for ttl from when
// it was first seen so, which is its expiry; a lease rewritten over a smaller
// range gave up the rest; and a part keeps its sighting and
// expiry while it stays uncovered (implementation §1.2.8).
func (c *coverage) read(leases []contention.Lease, now time.Time, ttl time.Duration) (lost []stretch, gaps []contention.Range) {
	live := map[string]contention.Lease{}
	ranges := make([]contention.Range, 0, len(leases))
	for _, l := range leases {
		live[l.Key] = l
		ranges = append(ranges, l.Range)
	}
	var vanished []stretch
	for k, l := range c.seen {
		// What a lease gave up, gone or rewritten over a smaller range.
		gone := []contention.Range{l.Range}
		if n, ok := live[k]; ok {
			gone = l.Range.Minus([]contention.Range{n.Range})
		}
		// The lifetime the lease had may be shorter than the current one: an
		// expiry is never later than the read that saw it gone.
		x := l.Written.Add(ttl)
		if x.After(now) {
			x = now
		}
		for _, g := range gone {
			vanished = append(vanished, stretch{Range: g, first: now, expiry: x})
		}
	}
	// Where vanished leases overlap, the older expiry holds.
	slices.SortFunc(vanished, func(a, b stretch) int { return a.expiry.Compare(b.expiry) })
	c.seen = live
	gaps = contention.Uncovered(ranges)
	c.total = len(leases) + len(gaps)
	var parts []stretch
	for _, g := range gaps {
		var held []contention.Range
		for _, sources := range [][]stretch{c.stretches, vanished} {
			for _, p := range sources {
				for _, r := range g.Within(p.Range) {
					for _, part := range r.Minus(held) {
						parts = append(parts, stretch{Range: part, first: p.first, expiry: p.expiry})
					}
				}
				held = append(held, p.Range)
			}
		}
		for _, part := range g.Minus(held) {
			parts = append(parts, stretch{Range: part, first: now})
		}
	}
	for i := range parts {
		if parts[i].expiry.IsZero() && now.Sub(parts[i].first) >= ttl {
			parts[i].expiry = parts[i].first
		}
		if !parts[i].expiry.IsZero() {
			lost = append(lost, parts[i])
		}
	}
	c.stretches = parts
	return lost, gaps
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

// openQuestion opens a question over previous, parts a question already named,
// and added, whose first attempt broadcasts the notices of added: the root's
// key first, then risk:coverage, write-if-absent with rev 0 or over the
// revision read, and then the announcement (architecture §3.15.2,
// implementation §1.2.8). Its since is the oldest expiry of its parts;
// uncontained are the partitions settled with run_uncontained, which it does
// not ask about.
func (m *monitor) openQuestion(ctx context.Context, head *globalconfig.Record, previous []stretch, uncontained []contention.Range, added []stretch, rev uint64) error {
	var since time.Time
	var kept []contention.Range
	for _, p := range previous {
		kept = append(kept, p.Range)
	}
	for _, p := range slices.Concat(previous, added) {
		if since.IsZero() || p.expiry.Before(since) {
			since = p.expiry
		}
	}
	q := &coverageQuery{Owner: m.id, Root: claim.OpenRoot(head.ConfigVersion, topicOperator), Attempts: []string{uuid.NewString()}}
	if err := m.putQuery(ctx, q); err != nil {
		return err
	}
	// Neighboring parts read as a single partition (implementation §1.2.8).
	var news []contention.Range
	for _, p := range added {
		news = append(news, p.Range)
	}
	r := contention.Risk{
		TaskID: q.last(), Requester: m.id, Attempts: 1, Since: since,
		Partitions: contention.Merge(slices.Concat(kept, news)), Added: contention.Merge(news), Uncontained: slices.Clone(uncontained),
	}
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
	log.Printf("network_monitor: %d partitions without coverage since %s: asking the operator", len(r.Partitions), since.Format(time.RFC3339))
	return m.ask(ctx, head, r, rev)
}

// ask announces the attempt risk:coverage names on hitl_contact_operator, from
// the root the role opened for it, and on its first attempt broadcasts one
// notice on network_risk per partition the question adds; then it records in
// the key that the attempt went out (architecture §3.15.7, implementation
// §1.2.8). A question this instance opened whose root it lost gets a root of
// its own.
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
		q = &coverageQuery{Owner: m.id, Root: claim.OpenRoot(head.ConfigVersion, topicOperator), Attempts: []string{r.TaskID}}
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
	if !r.Notified {
		for _, p := range r.Added {
			key := contention.CoverageKey(p)
			nd := map[string]any{
				"task_id": r.TaskID, "partition": p, "partitions_total": details["partitions_total"],
				"oldest_lease_expiry": details["oldest_lease_expiry"], "policy_in_effect": policy,
			}
			// A notice has network scope and belongs to no trace (architecture §3.15.7).
			ne, err := bus.NewEvent(bus.TypeNotice, m.id, key, map[string]any{"topic": topicNetworkRisk, "kind": kindCoverageLost, "details": nd})
			if err != nil {
				return permanent{err}
			}
			// One id per question and partition, whichever attempt sends it.
			ne.ID = coverageEventID(q.Root.TraceID, "notice:"+key)
			if err := ne.ValidateTopic(); err != nil {
				return permanent{err}
			}
			if err := bus.Publish(ctx, m.js, bus.SubjectNotice(topicNetworkRisk), ne); err != nil {
				return err
			}
		}
	}
	r.Announced, r.Notified = true, true
	value, _ := json.Marshal(r)
	if _, err := m.contention.Update(ctx, contention.RiskCoverageKey, value, rev); err != nil {
		// The next read finds the key not announced and announces it again,
		// which the stream deduplicates.
		return err
	}
	m.cov.renewed = time.Now()
	return nil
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
				// An answer to an attempt whose award the role never recorded
				// may be the real one: the question is asked again.
				if q.Assignees[e.Subject] == "" {
					m.reask.Store(true)
				}
				return nil
			}
			var d struct {
				Decision string `json:"decision"`
			}
			_ = json.Unmarshal(e.Data, &d) // a field of another type reads as absent
			decision := d.Decision
			// A decision outside the options is silence (architecture §3.5.2).
			if !slices.Contains(coverageOptions, decision) {
				if err := m.silence(ctx, *r, rev); err != nil {
					return err
				}
				break
			}
			if err := m.stamp(ctx, *r, rev, decision); err != nil {
				return err
			}
		case bus.TypeAborted:
			log.Printf("network_monitor: the coverage question %s was aborted: wait", e.Subject)
			if err := m.silence(ctx, *r, rev); err != nil {
				return err
			}
		case bus.TypeFailed:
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
				TaskID: coverageEventID(e.Subject, "reopen"), Requester: r.Requester, Attempts: r.Attempts + 1, PreviousAttempt: e.Subject,
				// The Spawner's close of a vacant round after round 1 ends the
				// ordinary rounds (architecture §3.5.2, §3.13.2).
				FinalRound: d.Vacant && r.Attempts > 1,
				Since:      r.Since, Partitions: r.Partitions, Added: r.Added, Notified: r.Notified, Uncontained: r.Uncontained,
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

// stamp writes the decision in risk:coverage: from then on, a partition the key
// names is not asked about again while the key lives (implementation §1.2.8).
// With run_uncontained, that is all the role does (architecture §3.15.7).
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
		key := contention.CoverageKey(p)
		ne, err := bus.NewEvent(bus.TypeNotice, m.id, key, map[string]any{"topic": topicNetworkRisk, "kind": kindCoverageLost,
			"details": map[string]any{"task_id": r.TaskID, "partition": p, "outcome": decisionWait}})
		if err != nil {
			return permanent{err}
		}
		ne.ID = coverageEventID(r.TaskID, "silence:"+key)
		if err := ne.ValidateTopic(); err != nil {
			return permanent{err}
		}
		if err := bus.Publish(ctx, m.js, bus.SubjectNotice(topicNetworkRisk), ne); err != nil {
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
