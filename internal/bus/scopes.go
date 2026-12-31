package bus

// The subject families of the Bus (implementation §1.2.1).
var families = []string{"task.>", "prop.>", "lease.>", "notice.>"}

// The JetStream resources outside the families: the Config Store's head and
// history (implementation §1.2.5) and the Task Broker's state (implementation §1.2.7).
const (
	BucketConfig = "config"
	BucketTasks  = "tasks"
	// BucketRates holds the rate tables, one key per rate_source (implementation §8.5).
	BucketRates = "rates"
	// BucketMonitor holds the Network Monitor's working aggregate (implementation §1.2.8).
	BucketMonitor = "network_monitor"
	StreamHistory = "config_history"
	// SubjectHistory prefixes each published version: config.history.<config_version>.
	SubjectHistory = "config.history"
	// BucketContention and BucketBudget are the Contention Registry, one bucket
	// per lifetime (architecture §3.15.2, implementation §1.2.10).
	BucketContention = "contention"
	BucketBudget     = "budget"
)

// ConsoleScope is the console's: it creates and updates the streams, consumers
// and buckets in the acts of deployment, and writes v0 (implementation §6,
// Installation and zobik init).
var ConsoleScope = Scope{
	Role:      "console",
	Publish:   []string{"$JS.API.>", "$KV." + BucketConfig + ".>", "$KV." + BucketRates + ".>", SubjectHistory + ".>"},
	Subscribe: []string{"_INBOX.>"},
}

// TapScope is zobik tap's: it subscribes to every family and publishes nothing.
// zobik init registers it only in a development binary.
var TapScope = Scope{
	Role:      "tap",
	Subscribe: families,
}

// PublishScope is zobik publish's: it publishes events by hand on the stream
// families, reads the configuration an announcement's task_embedding is
// generated under, and subscribes only to the inbox of the replies. zobik init
// registers it only in a development binary.
var PublishScope = Scope{
	Role:      "publish",
	Publish:   join([]string{"task.>", "prop.>", "notice.>"}, configRead, ratesRead),
	Subscribe: []string{"_INBOX.>"},
}

// The scopes of the structural roles. {{subject()}} expands to the identity's
// public nkey, so each permission that carries it names only its holder
// (implementation §1.2.1).
//
// Every role pulls from durable consumers named by its identity, which zobik init
// creates, and receives replies on an inbox of its own: InboxPrefix.
const self = "{{subject()}}"

// InboxPrefix is the reply prefix of identity's connection, the only inbox its
// scope lets it subscribe to.
func InboxPrefix(identity string) string { return "_INBOX." + identity }

var (
	consumerPub = []string{
		"$JS.API.CONSUMER.INFO.*." + self,
		"$JS.API.CONSUMER.MSG.NEXT.*." + self,
		"$JS.ACK.*." + self + ".>",
	}
	inboxSub = []string{"_INBOX." + self + ".>"}

	// configRead reads the head and a version of the history (architecture §2.3).
	configRead = []string{
		"$JS.API.STREAM.INFO.KV_" + BucketConfig,
		"$JS.API.DIRECT.GET.KV_" + BucketConfig + ".>",
		"$JS.API.STREAM.INFO." + StreamHistory,
		"$JS.API.DIRECT.GET." + StreamHistory,
		"$JS.API.DIRECT.GET." + StreamHistory + ".>",
	}

	// ratesRead reads and watches the rates bucket without writing it
	// (implementation §1.2.1, §8.5).
	ratesRead = kvRead(BucketRates)

	// participant is what a node publishes in the CNP cycle: its proposals and
	// renewals under its own identity, and the terminal events of any destination
	// (implementation §1.2.1).
	participant = []string{
		"prop." + self + ".>",
		"lease." + self + ".>",
		"task.completed.>",
		"task.failed.>",
	}
)

func join(lists ...[]string) []string {
	var out []string
	for _, l := range lists {
		out = append(out, l...)
	}
	return out
}

// ConfigScope is the Config Store's: it claims config_change and writes the
// head and the history (implementation §1.2.5).
var ConfigScope = Scope{
	Role: "config",
	Publish: join(consumerPub, configRead, participant, []string{
		"$KV." + BucketConfig + ".>",
		SubjectHistory + ".>",
	}),
	Subscribe: inboxSub,
}

// TaskBrokerScope is the Task Broker's: it re-announces, awards and rejects,
// receives the renewals on NATS core, keeps its state in its bucket and reads
// the contention bucket without writing it (implementation §1.2.1, §1.2.7). It
// is the only one that publishes task.assigned and task.rejected.
var TaskBrokerScope = Scope{
	Role: "task_broker",
	Publish: join(consumerPub, configRead, kvRead(BucketContention), []string{
		"task.announced.>",
		"task.assigned.*",
		"task.rejected.*",
		"$KV." + BucketTasks + ".>",
		"$JS.API.STREAM.INFO.KV_" + BucketTasks,
		"$JS.API.STREAM.UPDATE.KV_" + BucketTasks,
		"$JS.API.DIRECT.GET.KV_" + BucketTasks + ".>",
		"$JS.API.CONSUMER.CREATE.KV_" + BucketTasks + ".>",
		"$JS.API.CONSUMER.DELETE.KV_" + BucketTasks + ".>",
	}),
	Subscribe: join(inboxSub, []string{"lease.>"}),
}

// ContextScope is the Context Store's: it observes the terminal events to purge
// on trace close (implementation §1.2.9), and publishes no event.
var ContextScope = Scope{
	Role:      "context",
	Publish:   join(consumerPub, configRead),
	Subscribe: inboxSub,
}

// ChannelScope is the channel role's: it opens traces and their entry subtasks,
// and claims and closes the queries of its audience (architecture §3.5). It
// reads the rates bucket, as a node does, for the entry subtask's embedding
// (implementation §1.2.15), and the freeze keys of the contention bucket, on
// which it holds the delivery of the outcome (implementation §1.2.1, §1.2.12).
var ChannelScope = Scope{
	Role: "channel",
	Publish: join(consumerPub, configRead, ratesRead, participant, []string{
		"task.announced.>",
		"$JS.API.STREAM.INFO.KV_" + BucketContention,
		"$JS.API.DIRECT.GET.KV_" + BucketContention + ".$KV." + BucketContention + ".freeze.trace.>",
	}),
	Subscribe: inboxSub,
}

// SpawnerScope is the Spawner's: it claims the operator's requests on the
// fleet, the reviews and the vacant tasks, reads the configuration a node is
// provisioned under and the rates its embeddings are valued with, creates and
// deletes the nodes' durable consumers, observes the lease renewals, which
// tell it which node is busy, and announces the point query of the snapshot
// it archives with. It opens the operator's queries and broadcasts network_risk
// (architecture §3.13.1, §3.13.3, §3.13.10, §3.15.7, implementation §1.2.1,
// §1.2.4, §8.5).
var SpawnerScope = Scope{
	Role: "spawner",
	Publish: join(consumerPub, configRead, ratesRead, participant, []string{
		"task.announced.node_query",
		"task.announced.hitl_contact_operator",
		"notice.network_risk",
		"$JS.API.CONSUMER.CREATE.task.>",
		"$JS.API.CONSUMER.DELETE.task.>",
	}),
	Subscribe: join(inboxSub, []string{"lease.>"}),
}

// TracingCollectorScope is the Tracing Collector's: it observes every event that
// carries traceparent (architecture §3.2), claims and closes trace_query
// (architecture §3.10), and writes the Contention Registry's keys and the
// lifetime of its buckets (architecture §3.15.2, implementation §1.2.10). On a
// crossed budget it opens the operator's query, broadcasts trace_risk and
// aborts the entry subtask (architecture §3.15.2, §3.15.6).
var TracingCollectorScope = Scope{
	Role: "tracing_collector",
	Publish: join(consumerPub, configRead, participant,
		kvWrite(BucketContention), kvWrite(BucketBudget), []string{
			"task.announced.hitl_contact_operator",
			"task.aborted.>",
			"notice.trace_risk",
		}),
	Subscribe: inboxSub,
}

// kvRead reads and watches a bucket without writing it: a watch is an ordered
// consumer, with its flow control.
func kvRead(bucket string) []string {
	return []string{
		"$JS.API.STREAM.INFO.KV_" + bucket,
		"$JS.API.DIRECT.GET.KV_" + bucket + ".>",
		"$JS.API.CONSUMER.CREATE.KV_" + bucket,
		"$JS.API.CONSUMER.CREATE.KV_" + bucket + ".>",
		"$JS.API.CONSUMER.INFO.KV_" + bucket + ".>",
		"$JS.API.CONSUMER.DELETE.KV_" + bucket + ".>",
		"$JS.FC.KV_" + bucket + ".>",
	}
}

// kvWrite reads, writes and lists a bucket and updates its stream's lifetime.
func kvWrite(bucket string) []string {
	return []string{
		"$KV." + bucket + ".>",
		"$JS.API.STREAM.INFO.KV_" + bucket,
		"$JS.API.STREAM.UPDATE.KV_" + bucket,
		"$JS.API.DIRECT.GET.KV_" + bucket + ".>",
		"$JS.API.CONSUMER.CREATE.KV_" + bucket + ".>",
		"$JS.API.CONSUMER.DELETE.KV_" + bucket + ".>",
	}
}

// NetworkMonitorScope is the Network Monitor's: it observes the task, prop and
// notice families, keeps its aggregate in its bucket, claims and closes
// node_query, and announces node_review in the trace it opens for each review
// (architecture §3.5.1, §3.12.1, §3.12.3, implementation §1.2.8). It reads the
// coverage leases and writes risk:coverage, opens the operator's query on a
// partition without coverage and broadcasts network_risk (architecture
// §3.15.7, implementation §1.2.8).
var NetworkMonitorScope = Scope{
	Role: "network_monitor",
	Publish: join(consumerPub, configRead, participant, kvRead(BucketContention), []string{
		"task.announced.node_review",
		"task.announced.hitl_contact_operator",
		"notice.network_risk",
		"$KV." + BucketContention + "." + "risk.coverage",
		"$KV." + BucketMonitor + ".>",
		"$JS.API.STREAM.INFO.KV_" + BucketMonitor,
		"$JS.API.DIRECT.GET.KV_" + BucketMonitor + ".>",
		"$JS.API.CONSUMER.CREATE.KV_" + BucketMonitor + ".>",
		"$JS.API.CONSUMER.DELETE.KV_" + BucketMonitor + ".>",
	}),
	Subscribe: inboxSub,
}

// SecretsScope is the secrets role's: it uses the Bus only to read the
// configuration (implementation §1.2.18).
var SecretsScope = Scope{
	Role:      "secrets",
	Publish:   configRead,
	Subscribe: inboxSub,
}

// RoleScopes are the scopes zobik init registers for the structural roles.
var RoleScopes = []Scope{ConfigScope, TaskBrokerScope, ContextScope, ChannelScope, SpawnerScope, TracingCollectorScope, SecretsScope, NetworkMonitorScope}

// NodeScope is every node's: it announces, proposes and renews under its own
// identity, closes the tasks of any destination and pulls from its consumer
// (implementation §1.2.1). Its signing key is not the console's: the Spawner
// keeps it in its volume and issues the fleet's identities with it
// (implementation §6, The root and the split Operator Channel). It reads the
// rates bucket without writing it (implementation §8.5), and a trace's
// accumulated budget for the gates it opens (implementation §1.2.1).
var NodeScope = Scope{
	Role: "node",
	Publish: join(consumerPub, configRead, ratesRead, participant, []string{
		"task.announced.>",
		"$JS.API.STREAM.INFO.KV_" + BucketBudget,
		"$JS.API.DIRECT.GET.KV_" + BucketBudget + ".$KV." + BucketBudget + ".budget.>",
	}),
	Subscribe: inboxSub,
}
