// Package kafka implements github.com/go-jimu/components/message on Kafka
// with franz-go: NewPublisher returns a message.Publisher, and Consumer and
// ShareConsumer consume.
//
// # Choosing a consumer
//
// Choose by whether message handlers need the messages of one key in order:
//
//   - In order: Consumer, on a consumer group. One goroutine per partition,
//     so the partition count bounds concurrency. A FailurePolicy retries a
//     failed record in place or drops it; a Recoverer keeps dropped records.
//   - Any order: ShareConsumer, on a share group (Kafka 4.2+). WithConcurrency
//     sets concurrency. Retries and dead letters are the broker's.
//
// # Runtime composition
//
// Import this package and github.com/twmb/franz-go/pkg/kgo in runtime
// composition only, such as an internal/pkg/messagebus package; other code
// depends on components/message alone. Runtime composition takes these steps:
//
//  1. Build one client with NewClient for each consumer. A Consumer client
//     needs kgo.ConsumerGroup, kgo.DisableAutoCommit, and
//     kgo.BlockRebalanceOnPoll; a ShareConsumer client needs kgo.ShareGroup.
//     Either needs kgo.ConsumeTopics listing the topic of every Kind a message
//     handler subscribes to, the Kind itself by default; a Kind whose topic
//     is missing is never delivered.
//  2. Build a *message.PayloadRegistry, the publisher, and the consumer with
//     WithPayloadResolver(registry). The publisher may share the consumer's
//     client.
//  3. Hand the publisher, the registry, and the consumer as a
//     message.Subscriber to the bounded contexts, which register payloads and
//     subscribe message handlers before Run starts; see "Consuming" in package
//     message.
//  4. Supervise the consumer as a lifecycle.Runner, such as with
//     lifecycle.Group.AddRunner or lifecycle.Adapt; see "Readiness". Without
//     a supervisor, start Run on its own goroutine with a ctx that stays live
//     until the process is done with the consumer.
//  5. Shut down: call Shutdown with the shutdown deadline, wait for Run to
//     return, then close the client after every publisher sharing it has
//     stopped. Close closes it when WithCloseClient(true) was set. A client
//     serves one Run: to consume again, build a new client and consumer.
//
// Composition is done when the constructor returned no error, every
// subscribed Kind is registered and its topic consumed, and shutdown follows
// step 5. ExampleNewConsumer walks through the steps.
//
// # Mapping
//
// Publish writes Message.Payload to Record.Value with the Codec (protobuf by
// default) and Message.Key to Record.Key, so Kafka hash partitioning keeps one
// key on one partition, in order. OccurredAt becomes Record.Timestamp. ID,
// Kind, and OccurredAt also travel in the reserved headers jimu-message-id,
// jimu-message-kind, and jimu-message-occurred-at (see WithHeaderNames), and
// Message.Headers become record headers, except reserved names. The topic is
// the Kind string unless WithTopicResolver says otherwise. This package
// creates no topics.
//
// The consumers rebuild the Message from the record: Kind from the
// jimu-message-kind header (WithKindResolver for records from other
// producers), Key from Record.Key, ID from its header or a new random ID,
// OccurredAt from its header or Record.Timestamp, and Headers from the
// remaining headers. A record decodes only when its Kind is registered; an
// unregistered Kind fails at StageDecode with message.ErrUnknownKind.
//
// # Message handlers
//
// This contract holds for both consumers. The message handlers of one record
// run in subscription order and stop at the first error or panic. A panic is
// recovered as a StageHandle failure whose Err is a *PanicError. Delivery is
// at least once; see "Message handlers" in package message.
//
// Message handlers, the FailurePolicy, the ShareFailurePolicy, the Recoverer,
// and the ErrorObserver are called concurrently: make each safe for
// concurrent use and quick to return.
//
// Message handlers receive a ctx with the values of Run's ctx. It ends at the
// WithHandlerTimeout timeout, when set, or when the stop is forced, so the
// running ones finish their work on a graceful stop (see "Shutdown").
// Return promptly when ctx ends: at the timeout the consumer moves on, and a
// goroutine that ignores ctx keeps running alongside the retry of its record.
//
// A message handler marks a failure no retry can fix, such as invalid input,
// by wrapping message.ErrPermanent (see "Failures" in package message) or by
// returning NonRetryable(err). DefaultRetryable turns it down, so RetryPolicy
// applies OnExhausted at once and ReleaseOrRejectPolicy rejects the record.
// A custom Retryable, FailurePolicy, or ShareFailurePolicy keeps this promise
// to message handlers by turning down message.ErrPermanent, for example by
// calling DefaultRetryable.
//
// # Tracing and metrics
//
// WithPropagator extracts trace metadata from record headers onto each
// record's ctx, which decoding, the message handlers, the policies, the
// Recoverer, the observers, and the logs use. On Publish it injects the
// metadata into record headers, leaving the message's own headers and
// reserved names as they are. WithRecordContext then derives the ctx further,
// such as to copy what a kgo hook like kotel put on record.Context. Derive the
// result from ctx and only add values, so Shutdown, a forced stop, and
// WithHandlerTimeout still apply:
//
//	kafka.WithRecordContext(func(ctx context.Context, r *kgo.Record) context.Context {
//		return trace.ContextWithSpanContext(ctx, trace.SpanContextFromContext(r.Context))
//	})
//
// WithObserver notifies an observe.Observer around each operation. Operations
// have Component observe.ComponentMessage, so an Observer names their fields
// as the logs do (message_kind, message_id, message_key), and Queue is the
// topic:
//
//	Action   Role      Kind  Key         ID          Queue  Attempt
//	publish  producer  yes   record key  message ID  yes
//	consume  consumer  yes   record key  message ID  yes    yes
//	recover            yes   record key  message ID  yes    yes
//
// consume spans a record's decoding and message handlers, continuing the
// trace WithPropagator extracted; recover spans one Recoverer call. A message
// handler wrapped with message.Observing adds a "handle" operation inside
// consume.
//
// # Consumer failures
//
// A decode error (StageDecode), a Kind with no message handler
// (StageUnhandled), and a message handler error (StageHandle) are
// message-level failures. The FailurePolicy passed to NewConsumer decides
// each one, given Error.Attempt and Error.FirstAttemptAt:
//
//   - RetryPolicy retries a failure in place: the record stays uncommitted,
//     its partition is rewound to it and paused for the WithRetryBackoff
//     delay, and the record is handled again before any later record of its
//     partition. It spends its budget only on failures its Retryable accepts.
//   - DropAndCommitPolicy drops every failure at once.
//   - A FailurePolicyFunc decides with code of its own.
//
// The default WithRetryBackoff is exponential from 1s to 1m with full jitter:
// each delay is random between 0 and its cap, so a retry can follow a failure
// almost at once.
//
// A record retried in place holds up the rest of its partition until it is
// settled. Size RetryPolicy's budget by the outage the partition may wait for:
//   - MaxAttempts alone, 3 by default, settles a record within seconds under
//     the default backoff, sooner than most dependency outages end.
//   - UnlimitedAttempts with MaxElapsed rides out an outage up to MaxElapsed,
//     then settles the record.
//   - UnlimitedAttempts alone settles a Retryable failure only when the record
//     succeeds: a record that fails on every attempt stalls its partition
//     until a fix is deployed. Alert on consumer lag, and on repeated
//     StageHandle failures at one offset through the ErrorObserver.
//
// DefaultRetryable accepts message handler panics and timeouts, which a
// malformed record repeats on every attempt. Under a large budget, turn panics
// down:
//
//	kafka.RetryPolicy(kafka.RetryConfig{
//		UnlimitedAttempts: true,
//		MaxElapsed:        30 * time.Minute,
//		Retryable: func(f kafka.Error) bool {
//			return kafka.DefaultRetryable(f) && !errors.Is(f.Err, kafka.ErrHandlerPanic)
//		},
//	})
//
// Attempts and FirstAttemptAt are kept in memory for the head of each
// partition, while that record stays the head in this process, even across a
// rebalance that hands the partition back; a restart, or another member
// taking the partition, starts them again.
//
// # Recoverer
//
// The Consumer keeps dropped records through the Recoverer set with
// WithRecoverer, for example in a failed-messages table; it publishes no retry
// or dead-letter records. The Recoverer gets a dropped record, as an Error
// with Final set, before its offset is committed. When it returns nil the
// record is settled. When it returns an error, the failure is observed at
// StageRecover, matching ErrRecoverFailed, and the record stays at the head of
// its partition: after the backoff the Recoverer is called again, without the
// message handlers. Alert on StageRecover, since the partition waits meanwhile.
// Without a Recoverer a dropped message is lost, and the ErrorObserver sees
// its Error with Final set.
//
// # Consumer offsets and rebalances
//
// A batch is the records of one poll, at most WithMaxPollRecords. The
// Consumer splits a batch by partition and handles the partitions
// concurrently, each in offset order, until the head of the partition is a
// record that is not settled. A record is settled when its message handlers
// succeed, or when it is dropped and the Recoverer, if any, returned nil.
//
// After the whole batch, the Consumer commits each partition's settled
// records in one commit, pauses the partitions waiting for a backoff, rewinds
// each partition with records left to its head, and then allows the group to
// rebalance. kgo.BlockRebalanceOnPoll holds rebalances until then, so every
// commit is for a partition still assigned. The price: a batch must finish
// within the client's kgo.RebalanceTimeout, and its slowest partition holds up
// the commit and rebalance of all. Keep the records of one partition in a
// batch, which WithMaxPollRecords bounds, times WithHandlerTimeout below
// kgo.RebalanceTimeout. A member that holds a rebalance too long loses its
// group session: franz-go rejoins by itself, and the uncommitted records of
// the batch are delivered again.
//
// # Share groups
//
// The ShareConsumer handles each batch with at most WithConcurrency message
// handlers at once and acknowledges every record before the next poll:
// accepted when its message handlers succeed, otherwise as the
// ShareFailurePolicy decides. A batch holds one record per message handler by
// default. The broker delivers a released record again, with Error.Attempt,
// the delivery count, incremented, up to the group's
// share.delivery.count.limit (5 by default). It archives a rejected or
// exhausted record, or writes it to the group's dead-letter topic when it
// supports KIP-1191 (share.version 2) and the group is configured for one.
// A release on the last allowed delivery is reported with Error.Final set
// (see WithDeliveryLimit).
//
// The broker locks each delivered record for share.record.lock.duration.ms
// (30s by default) from the fetch, and delivers it again once the lock
// expires. The ShareConsumer ends the message handlers' ctx a margin before
// the lock does, and releases a record whose lock has nearly run out without
// handling it. A record that waits in the client is still locked, so keep the
// client's fetches small (kgo.ShareMaxRecords, about WithConcurrency) and
// message handlers well within the lock. Set share.auto.offset.reset to
// earliest on the group to consume records that predate it.
//
// # Readiness
//
// Run first reaches a broker with kgo.Client.Ping, on a ctx that Shutdown
// ends, and only then polls; Ready closes once the ping succeeded. When no
// broker answers, Run returns an error matching ErrUnreachable, which fails
// a supervisor's Start before the components after the consumer start (see
// "Readiness" in package lifecycle). A Shutdown during the ping makes Run
// return nil. The ping checks connectivity only: joining the group and
// receiving partitions happen later, in the background of the polls.
//
// # Poll errors
//
// Each poll error is observed at StagePoll. Data loss (*kgo.ErrDataLoss) and a
// lost group session (*kgo.ErrGroupSession) are informational: franz-go
// recovers by itself, and Run goes on. Any other error stops Run when the
// poll brought no records.
//
// # Shutdown
//
// Shutdown(ctx) stops a consumer in the two phases of "Two-phase shutdown" in
// package lifecycle, where ctx carries the shutdown deadline:
//
//   - Graceful: Run polls no more. The Consumer stops each partition before
//     its next record; the ShareConsumer releases the records it has not
//     started. Running message handlers finish, and their records are settled
//     as at any other time. The Consumer then commits the settled records and
//     rewinds the rest; the ShareConsumer flushes its acknowledgements. Run
//     returns nil, and then Shutdown returns nil.
//   - Forced, when Shutdown's ctx ends first: the message handlers' ctx is
//     canceled and Shutdown returns ctx.Err() without waiting for Run. A
//     record whose message handler fails after the force, such as one cut
//     short, is left for redelivery (the Consumer leaves it uncommitted, the
//     ShareConsumer releases it) without the policy, the ErrorObserver, or a
//     log. Run returns nil once its message handlers have returned, up to the
//     rest of their timeout; without WithHandlerTimeout, a message handler
//     that ignores ctx holds Run indefinitely.
//
// Ending Run's ctx starts the same graceful stop, without a deadline. Shutdown
// before Run makes Run return nil without polling; Shutdown after Run
// returned, and a second Shutdown, return nil once Run has returned. The ended
// ctx is not observed as a poll failure. Commits and acknowledgement flushes
// run on a ctx detached from Run's, bounded by a timeout, so a forced stop
// still completes them.
//
// With WithHandlerTimeout set, make Shutdown's ctx outlast it, or a running
// message handler is canceled before its timeout. Treat an error from Run as
// fatal: stop or restart the process.
//
// # Logging
//
// Both consumers log through WithLogger with ctx, so the logger's slog
// handler can add attributes from ctx such as a trace ID. Pass KgoLogger to
// kgo.WithLogger for the franz-go client's own logs.
//
// Every message is a constant string; filter on it. Attributes:
//
//   - kafka_topic, kafka_partition, kafka_offset locate a record.
//   - message_kind and message_id name the message once it decoded.
//   - stage, attempt, final, and error describe a failure, as in Error.
//   - consumer_group or share_group is on every log of a consumer built by
//     NewConsumer or NewShareConsumer.
//   - Durations are integer milliseconds: elapsed_ms, backoff_ms,
//     timeout_ms, rebalance_timeout_ms.
//
// Levels follow whether anything was lost:
//
//   - Error, a message lost or Run stopping: "kafka message dropped" (no
//     Recoverer), "kafka message stopping consumer", "kafka commit failed",
//     "kafka consumer stopped" with an error, "kafka message rejected",
//     "kafka message released on last delivery", "kafka message failure
//     accepted", "kafka acks flush failed", and "kafka share consumer
//     stopped" with an error.
//   - Warn, a failure that heals by itself or needs a look before it costs:
//     "kafka message retrying", "kafka message recovered" (dropped, kept by
//     the Recoverer), "kafka recoverer failed", "kafka message released",
//     "kafka record lock expiring, released unhandled", "kafka poll error",
//     "kafka batch slow" (a batch used half of kgo.RebalanceTimeout), "kafka
//     handler still running after timeout", and "kafka handler still running
//     at shutdown".
//   - Info, lifecycle: "kafka consumer started", "kafka consumer stopped",
//     and the share consumer's pair.
//   - Debug, the steady state: "kafka batch handled" (batch_records,
//     batch_partitions, committed_records, elapsed_ms), "kafka partition
//     paused", and "kafka partition resumed".
//
// A handled message is not logged here; wrap message handlers with
// message.Logging to log each one at Debug.
//
// # Errors
//
// Compare Error.Err, and the errors Run and Publish return, with errors.Is
// against the Err* sentinels of this package and of package message: they
// are often wrapped with their cause.
package kafka
