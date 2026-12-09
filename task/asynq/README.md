# Asynq Task

Asynq provider for `github.com/go-jimu/components/task`, built on
`github.com/hibiken/asynq`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/task/asynq` prints: where the import belongs, the
`Client`, `Worker`, and `Scheduler` roles, the task and option mapping, the
processing outcomes (retry, `task.ErrPermanent` as `asynq.SkipRetry`, archive),
task ID retention and `task.ErrDuplicate`, `lifecycle` integration, and where
failures after startup surface. This README walks through complete programs;
`example_test.go` runs the `ErrPermanent` translation and compiles each role.

## Install

```sh
go get github.com/go-jimu/contrib/task/asynq@latest
```

## Enqueue

```go
package main

import (
	"context"
	"time"

	"github.com/go-jimu/components/task"
	taskasynq "github.com/go-jimu/contrib/task/asynq"
	"github.com/hibiken/asynq"
)

type ReviewDocument struct {
	ID string `json:"id"`
}

func enqueue(ctx context.Context) error {
	def := task.Definition{Kind: "document.review.v1", Queue: "reconcile"}

	registry := task.NewSchemaRegistry()
	if err := task.RegisterSchema[ReviewDocument](registry, def); err != nil {
		return err
	}

	client := taskasynq.NewRedisClient(asynq.RedisClientOpt{Addr: "localhost:6379"})
	defer client.Close()

	t, err := registry.NewJSON(ReviewDocument{ID: "doc-1"}, task.WithID("review:doc-1"))
	if err != nil {
		return err
	}

	return client.Enqueue(ctx, t, task.WithDelay(30*time.Second), task.WithMaxRetry(3))
}
```

Validate the options first when they come from configuration; the `Client`
passes them to asynq as they are. Wrap `Client` once with
`task.PropagatingEnqueuer` to inject trace headers on every enqueue.

## Handle

```go
package main

import (
	"context"

	"github.com/go-jimu/components/task"
	taskasynq "github.com/go-jimu/contrib/task/asynq"
	"github.com/hibiken/asynq"
)

type ReviewDocument struct {
	ID string `json:"id"`
}

func run(ctx context.Context) error {
	def := task.Definition{Kind: "document.review.v1", Queue: "reconcile"}
	registry := task.NewSchemaRegistry()

	worker := taskasynq.NewRedisWorker(
		asynq.RedisClientOpt{Addr: "localhost:6379"},
		asynq.Config{Queues: map[string]int{"reconcile": 1}},
	)

	if err := task.Bind(registry, worker, def, func(ctx context.Context, t task.Task, review *ReviewDocument) error {
		_ = review
		return nil
	}); err != nil {
		return err
	}

	return worker.Run(ctx)
}
```

`asynq.Config.Queues` must list `reconcile`, or the worker never reads that
queue.

## Logging & Middleware

Wrap task handlers with `task.Propagating`, `task.Observing`, `task.Logging`,
and `task.Recover`, and hand asynq the same logger for its own logs:

```go
worker := taskasynq.NewRedisWorker(redisOpt, asynq.Config{
	Queues: map[string]int{"reconcile": 1},
	Logger: taskasynq.NewLogger(logger), // Redis errors, shutdown
})
err := task.Bind(registry, worker, def, handleReview,
	task.WithMiddleware(
		task.Propagating(propagator),
		task.Observing(observer),
		task.Logging(logger), // before Recover, so it logs panics too
		task.Recover(),
	),
)
```

A failure asynq retries is logged at Warn, and the last attempt, an
`ErrPermanent` error, or a panic at Error, so `asynq.Config.ErrorHandler` needs
no log of its own; use it for metrics. See "Logging" in the package
documentation.

## Periodic Task

Keep business work in a task handler; the scheduler only enqueues the task.
Build the scheduler in runtime wiring; application code provides the
`task.Periodic`.

```go
package main

import (
	"context"
	"time"

	"github.com/go-jimu/components/task"
	taskasynq "github.com/go-jimu/contrib/task/asynq"
	"github.com/hibiken/asynq"
)

func runScheduler(ctx context.Context, t task.Task) error {
	scheduler := taskasynq.NewRedisScheduler(
		asynq.RedisClientOpt{Addr: "localhost:6379"},
		&asynq.SchedulerOpts{},
	)

	schedule, err := task.CronSchedule("0 2 * * *", task.WithLocation("Asia/Shanghai"))
	if err != nil {
		return err
	}
	periodic, err := task.NewPeriodic(
		"document.daily_review",
		schedule,
		t,
		task.WithUnique(23*time.Hour),
		task.WithMaxRetry(3),
	)
	if err != nil {
		return err
	}
	if err := scheduler.RegisterPeriodic(periodic); err != nil {
		return err
	}
	return scheduler.Run(ctx)
}
```

To disable a periodic producer from runtime configuration, skip constructing or
registering its `Periodic`.
