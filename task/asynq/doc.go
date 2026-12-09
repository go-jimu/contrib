// Package asynq adapts github.com/hibiken/asynq, a Redis-backed task queue,
// to github.com/go-jimu/components/task. Only runtime composition, such as
// an internal/pkg/task package, imports it and github.com/hibiken/asynq: it
// builds the roles below and supervises them through package lifecycle.
//
// # Roles
//
//   - Client is the task.Enqueuer of every process that enqueues; wrap it
//     once with task.PropagatingEnqueuer.
//   - Worker runs the registered task handlers, one per task.Kind.
//     asynq.Config.Queues maps each queue the worker reads to its priority
//     weight and defaults to {"default": 1}: list every Definition.Queue the
//     worker processes.
//   - Scheduler enqueues task.Periodic values on their schedules. Every
//     running Scheduler enqueues on every fire, so run one per deployment, or
//     set WithUnique on each periodic task with a TTL shorter than its
//     interval, which suppresses a duplicate fire yet lets the next one
//     through.
//
// # Mapping
//
// Task.Kind becomes the asynq task type, Task.Payload the payload, and
// Task.Headers the headers. Task.PayloadCodec travels in the reserved header
// PayloadCodecHeader, removed before handling. Task.Queue becomes
// asynq.Queue, "" meaning asynq's "default" queue, and Task.ID becomes
// asynq.TaskID. On the worker, Task.Queue is the queue the task came from and
// Task.ID is empty; task.ExecutionInfoFromContext gives the task ID (the
// caller's WithID value, or one asynq generated), the retry count, and max
// retry.
//
// Enqueue options map to asynq options: WithDelay to ProcessIn, WithProcessAt
// to ProcessAt, WithMaxRetry to MaxRetry (asynq defaults to 25), WithTimeout
// to Timeout, WithDeadline to Deadline, and WithUnique to Unique. A cron
// schedule becomes its spec, prefixed with CRON_TZ=<location> when
// WithLocation is set; an interval schedule becomes "@every <interval>".
//
// Client passes an unvalidated policy to asynq as is: with both WithDelay and
// WithProcessAt, WithProcessAt wins; a negative WithDelay processes at once; a
// negative WithMaxRetry means no retries; a WithUnique TTL below one second
// makes Enqueue fail with an asynq error.
//
// # Processing outcomes
//
//   - Handle returns nil: asynq deletes the task at once, as this adapter
//     sets no asynq.Retention.
//   - Handle returns an error, task.ErrUnhandledKind, a timeout, and a passed
//     deadline included: asynq retries the task after a backoff
//     (asynq.Config.RetryDelayFunc) until it has retried MaxRetry times, then
//     archives it.
//   - Handle returns an error wrapping task.ErrPermanent, such as a payload
//     decode error: HandlerRouter wraps it with asynq.SkipRetry too, and
//     asynq archives the task at once.
//   - Handle panics: asynq recovers and retries as for an error. Wrap the
//     task handler with task.Recover to get an error matching task.ErrPanic.
//
// Archived tasks stay in Redis until asynq trims the archive (at 10,000 tasks
// or after 90 days) or an operator deletes or runs them with asynq tooling.
//
// # Task ID and duplicates
//
// asynq scopes a task ID to its queue and holds it while the task is
// pending, scheduled, active, waiting to retry, or archived; completion frees
// it. While the ID is held, Enqueue returns an error matching
// task.ErrDuplicate, which thus means "this work is already scheduled or has
// failed" until asynq tooling deletes or runs the archived task, or asynq
// trims it.
//
// When an ID names work that must run again whenever it is enqueued, such as
// a reconciliation keyed by its entity, build the Client with
// WithArchivedReplacement. Enqueue then deletes the archived task of the same
// ID that holds the ID or the WithUnique lock, and enqueues the new one, so
// ErrDuplicate means only "this work is already scheduled or running".
//
// WithUnique(ttl) compares task kind, payload, and queue, and holds its lock
// until the TTL expires or the task completes successfully. Enqueue reports a
// suppressed duplicate as task.ErrDuplicate too.
//
// # Lifecycle
//
// Constructors and registration start nothing; Worker.Register and
// Scheduler.RegisterPeriodic work before and after Start. Worker and
// Scheduler implement lifecycle.Service without lifecycle.Exiter, since
// asynq's loops never stop on their own:
//
//   - Start pings Redis within ctx, then starts asynq. It returns ctx.Err()
//     when ctx ends first; an error matching ErrUnreachable when Redis does
//     not answer, so a Group's startup fails instead of leaving a worker that
//     fetches nothing; lifecycle.ErrAlreadyRunning; lifecycle.ErrStopped
//     after Shutdown; or asynq's startup error. A failed Start may be
//     retried.
//   - Shutdown stops asynq and waits for it up to ctx: a Worker stops
//     fetching and waits for running tasks up to asynq's ShutdownTimeout. It
//     returns nil once stopped or when Start never succeeded, or ctx.Err()
//     when ctx ends first, while asynq keeps stopping in the background. It
//     is idempotent.
//
// Failures after startup surface through asynq hooks:
// asynq.Config.ErrorHandler for task handler errors,
// asynq.Config.HealthCheckFunc for Redis connectivity, and
// asynq.SchedulerOpts.PostEnqueueFunc for periodic enqueue outcomes.
//
// Shut down the Worker and Scheduler first, then Close the Client once
// nothing enqueues through it.
//
// # Logging
//
// Wire both log sources to one *slog.Logger:
//
//   - Task handler outcomes: wrap each task handler with task.Logging, as
//     "Middleware" in package task shows. The worker supplies the retry count
//     and MaxRetry it needs to log a retried failure at Warn and a final one
//     at Error, so asynq.Config.ErrorHandler needs no log; use it for metrics
//     or alerts.
//   - asynq's own logs, such as Redis connection errors, shutdown progress,
//     and scheduler activity: set asynq.Config.Logger and
//     asynq.SchedulerOpts.Logger to NewLogger(logger). asynq.Config.LogLevel,
//     Info by default, filters before the slog handler does.
package asynq
