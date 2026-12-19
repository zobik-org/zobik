package taskbroker

import (
	"context"
	"log"
	"strings"

	"zobik.org/zobik/internal/bus"
	"zobik.org/zobik/internal/contention"
	"zobik.org/zobik/internal/signing"
)

func isHITL(topic string) bool { return strings.HasPrefix(topic, signing.HITLPrefix) }

// exempt is what every brake leaves admitted: the table of architecture §3.7.7
// minus intake, which is administering the network and talking to a human
// (architecture §3.15.3, §3.18).
func exempt(topic string) bool { return bus.StructuralTopics[topic] || isHITL(topic) }

// The values of network_admission (architecture §3.18).
const (
	admissionOpen   = "open"
	admissionDrain  = "drain"
	admissionFrozen = "frozen"
)

// admits is the network pause's predicate over a topic identifier: drain
// rejects intake, and frozen also every emergent topic (architecture §3.18). An
// unknown value admits nothing, which is where the schema's enum leaves a
// snapshot this binary cannot read.
func admits(admission, topic string) bool {
	switch admission {
	case admissionOpen:
		return true
	case admissionDrain:
		return topic != bus.TopicIntake
	case admissionFrozen:
		return exempt(topic)
	}
	return false
}

// The values of budget_coverage_policy (architecture §3.15.7).
const (
	coverageFailClosed = "fail_closed"
	coverageFailOpen   = "fail_open"
)

// contained is the cost containment's predicate: a trace without a live lease
// that covers it is not admitted under fail_closed (architecture §3.15.7), and
// a frozen one never (architecture §3.15.3). A predicate the Task Broker could
// not read does not admit (implementation §1.2.7).
func (b *broker) contained(ctx context.Context, policy, topic, traceID string) bool {
	if exempt(topic) {
		return false
	}
	switch policy {
	case coverageFailOpen:
	case coverageFailClosed:
		leases := b.leases.Load()
		if leases == nil {
			log.Printf("task_broker: the coverage leases are unread: %s is not admitted", traceID)
			return true
		}
		if !contention.Covered(*leases, traceID) {
			return true
		}
	default:
		return true
	}
	frozen, err := contention.Frozen(ctx, b.contention, traceID)
	if err != nil {
		log.Printf("task_broker: reading the freeze of %s: %v", traceID, err)
		return true
	}
	return frozen
}

// readLeases lists the live coverage leases; a failed listing leaves them
// unread until the next one succeeds (implementation §1.2.7).
func (b *broker) readLeases(ctx context.Context) error {
	leases, err := contention.Leases(ctx, b.contention)
	if err != nil {
		b.leases.Store(nil)
		return err
	}
	b.leases.Store(&leases)
	return nil
}
