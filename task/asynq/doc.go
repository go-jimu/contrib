// Package asynq adapts github.com/hibiken/asynq, a Redis-backed task queue,
// to github.com/go-jimu/components/task.
//
// # Runtime composition
//
// Import this package and github.com/hibiken/asynq in runtime composition
// only, such as an internal/pkg/task package. Runtime composition builds the
// Client, Worker, and Scheduler, registers handlers and periodic tasks on
// them, and supervises them through github.com/go-jimu/components/lifecycle.
// Application code depends on task.Enqueuer, registers task.Handler values
// (or uses task.Bind[T]), and provides task.Periodic values. EnqueueInfo
// returns *asynq.TaskInfo, so call it from runtime composition.
//
// # Roles
//
//   - Client implements task.Enqueuer for every process that enqueues. Build
//     it with NewRedisClient, or NewClient around an existing *asynq.Client.
//     Wrap it with task.PropagatingEnqueuer to inject trace metadata on every
//     enqueue.
//   - Worker processes tasks. Build it with NewRedisWorker, or NewWorker
//     around an *asynq.Server, register one task.Handler per task.Kind, and
//     manage it as a lifecycle.Service. asynq.Config.Queues maps each queue the worker reads to
//     its priority weight and defaults to {"default": 1}: list every
//     Definition.Queue the worker processes.
//   - Scheduler enqueues task.Periodic values on their schedules. Build it
//     with NewRedisScheduler; nil *asynq.SchedulerOpts means asynq defaults.
//     It implements task.PeriodicRegistrar and lifecycle.Service. Every
//     running scheduler enqueues on every fire, so run
//     one per deployment, or set WithUnique on each periodic task with a TTL
//     shorter than its interval, which suppresses a duplicate fire yet lets
//     the next one through.
//   - HandlerRouter is the asynq.Handler inside Worker. Use it directly to
//     serve task handlers from an asynq.Server you start yourself.
//
// # Mapping
//
// Task.Kind becomes the asynq task type, Task.Payload the asynq payload, and
// Task.Headers the asynq headers. Task.PayloadCodec travels in the reserved
// header PayloadCodecHeader, which the adapter removes before handling.
// Task.Queue becomes asynq.Queue, "" meaning asynq's "default" queue, and
// Task.ID becomes asynq.TaskID. On the worker, Task.Queue is the queue the
// task came from and Task.ID is empty; task.ExecutionInfoFromContext gives
// the task ID (the caller's WithID value, or one asynq generated), the retry
// count, and max retry.
//
// Enqueue options map to asynq options: WithDelay to ProcessIn, WithProcessAt
// to ProcessAt, WithMaxRetry to MaxRetry (asynq defaults to 25), WithTimeout
// to Timeout, WithDeadline to Deadline, and WithUnique to Unique. A cron
// schedule becomes its spec, prefixed with CRON_TZ=<location> when WithLocation
// is set; an interval schedule becomes "@every <interval>".
//
// The caller validates enqueue policy, as task.Enqueuer states, and Client
// passes an unvalidated policy to asynq as is: with both WithDelay and
// WithProcessAt, WithProcessAt wins; a negative WithDelay processes at once; a
// negative WithMaxRetry means no retries; a WithUnique TTL below one second
// makes Enqueue fail with an asynq error.
//
// # Processing outcomes
//
//   - Handle returns nil: the task completes and asynq deletes it at once,
//     since this adapter sets no asynq.Retention, freeing its ID.
//   - Handle returns an error: asynq retries the task after a backoff
//     (asynq.Config.RetryDelayFunc) until it has been retried MaxRetry times,
//     then archives it. task.ErrUnhandledKind, a timeout, and a passed deadline
//     count as such errors.
//   - Handle returns an error wrapping task.ErrPermanent (aliased to
//     retry.ErrPermanent), including a payload decode error: HandlerRouter adds
//     asynq.SkipRetry, and asynq archives the task at once.
//   - Handle panics: asynq recovers the panic and retries the task like an
//     error. Wrap the handler with task.Recover to get an error matching
//     task.ErrPanic.
//
// Archived tasks stay in Redis until asynq trims the archive (at 10,000 tasks
// or after 90 days) or an operator deletes or runs them with asynq tooling.
//
// # Task ID and duplicates
//
// asynq scopes a task ID to its queue. Within a queue it keeps the ID while
// the task is pending, scheduled, active, waiting to retry, or archived, and
// frees it when the task completes. While asynq keeps the ID, Enqueue returns
// an error matching task.ErrDuplicate. Because no Retention is set, an
// archived failure keeps its ID too: enqueueing that ID again returns
// task.ErrDuplicate until the archived task is deleted, run, or trimmed. Treat
// ErrDuplicate as "this work is already scheduled or has failed", and resolve
// archived failures with asynq tooling.
//
// When an ID names work that must run again whenever it is enqueued, such as
// a reconciliation keyed by its entity, build the Client with
// WithArchivedReplacement. Enqueue then deletes an archived task holding the
// ID and enqueues the new one, and ErrDuplicate means only "this work is
// already scheduled or running".
//
// WithUnique(ttl) compares task kind, payload, and queue. asynq holds the
// uniqueness lock until the TTL expires or the task completes successfully.
// Enqueue reports a suppressed duplicate as an error matching
// task.ErrDuplicate, the same as an ID conflict: either way the work is
// already queued, so application code handles both with one errors.Is.
//
// # Lifecycle
//
// Construction and registration start nothing, and Worker.Register and
// Scheduler.RegisterPeriodic work before and after Start. Worker and
// Scheduler are each a lifecycle.Service, not a lifecycle.Runner: asynq's
// own Start returns once its background loops run, so there is no blocking
// loop to supervise. Add them to a lifecycle.Group with Add, or call Start
// and Shutdown from other lifecycle hooks:
//
//   - Start pings Redis within ctx, then starts the asynq background loops.
//     It fails with an error matching ErrUnreachable when Redis does not
//     answer, so a Group's startup fails instead of leaving a worker that
//     fetches nothing; a failed Start may be retried.
//   - Shutdown stops fetching and waits for running tasks up to ctx (or
//     asynq's ShutdownTimeout). It is idempotent, and Start after it returns
//     lifecycle.ErrStopped.
//
// asynq's loops do not stop on their own after Start, so neither type is a
// lifecycle.Exiter.
//
// Failures after startup surface through asynq hooks:
// asynq.Config.ErrorHandler for handler errors,
// asynq.Config.HealthCheckFunc for Redis connectivity, and
// asynq.SchedulerOpts.PostEnqueueFunc for periodic enqueue outcomes.
//
// Shut down the Worker and Scheduler first, then Close the Client once
// nothing enqueues through it.
//
// # Logging
//
// Logs come from two places; wire both to one *slog.Logger:
//
//   - Handler outcomes: wrap each handler with task.Logging, before
//     task.Recover in task.Chain. The adapter puts the retry count and MaxRetry
//     into task.ExecutionInfo, so a failure asynq retries is logged at Warn and
//     the last attempt, an ErrPermanent error, or a panic at Error.
//     asynq.Config.ErrorHandler then needs no log of its own; use it for
//     metrics or alerts.
//   - asynq itself: set asynq.Config.Logger and asynq.SchedulerOpts.Logger to
//     NewLogger(logger) for Redis connection errors, shutdown progress, and
//     scheduler activity. asynq.Config.LogLevel (Info by default) filters
//     before the slog handler does.
package asynq
