package asynq_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/task"
	taskasynq "github.com/go-jimu/contrib/task/asynq"
	"github.com/hibiken/asynq"
)

type welcomeEmail struct {
	UserID string `json:"user_id"`
}

// ExampleHandlerRouter shows how handler errors reach asynq: an error
// wrapping task.ErrPermanent also matches asynq.SkipRetry, so asynq archives
// the task at once; any other error is retried.
func ExampleHandlerRouter() {
	router := taskasynq.NewHandlerRouter()
	h, err := task.NewHandler("email.welcome", func(_ context.Context, _ task.Task, payload *welcomeEmail) error {
		if payload.UserID == "deleted" {
			return fmt.Errorf("%w: user is deleted", task.ErrPermanent)
		}
		return errors.New("smtp unavailable")
	}, task.WithDecodeCodec(task.JSONCodec))
	if err != nil {
		panic(err)
	}
	if err := router.Register(h); err != nil {
		panic(err)
	}

	for _, body := range []string{`{"user_id":"deleted"}`, `{"user_id":"user-1"}`} {
		err := router.ProcessTask(context.Background(), asynq.NewTask("email.welcome", []byte(body)))
		fmt.Println(errors.Is(err, asynq.SkipRetry), err)
	}

	// Output:
	// true skip retry for the task: permanent failure: user is deleted
	// false smtp unavailable
}

// ExampleNewRedisClient composes the Client in runtime code and hands it to
// application code as a task.Enqueuer. It needs Redis, so it is compiled but
// not run.
func ExampleNewRedisClient() {
	client := taskasynq.NewRedisClient(asynq.RedisClientOpt{Addr: "localhost:6379"})
	defer client.Close()

	var enqueuer task.Enqueuer = client

	t, err := task.NewJSON(
		task.Definition{Kind: "email.welcome", Queue: "mailers"},
		welcomeEmail{UserID: "user-1"},
		task.WithID("welcome-email:user-1"),
	)
	if err != nil {
		panic(err)
	}
	opts := []task.EnqueueOption{task.WithDelay(time.Minute), task.WithMaxRetry(3)}
	if err := task.NewEnqueueOptions(opts...).Validate(); err != nil {
		panic(err) // the caller validates; Enqueue does not
	}

	err = enqueuer.Enqueue(context.Background(), t, opts...)
	if errors.Is(err, task.ErrDuplicate) {
		// Pending, retrying, or archived after failing: already scheduled.
		err = nil
	}
	if err != nil {
		panic(err)
	}
}

// ExampleNewRedisWorker composes a Worker in runtime code. It needs Redis, so
// it is compiled but not run.
func ExampleNewRedisWorker() {
	logger := slog.Default()
	worker := taskasynq.NewRedisWorker(
		asynq.RedisClientOpt{Addr: "localhost:6379"},
		asynq.Config{
			// List every Definition.Queue this worker processes.
			Queues: map[string]int{"mailers": 1},
			// asynq's own logs: Redis errors, shutdown, lease extensions.
			Logger: taskasynq.NewLogger(logger),
			// task.Logging below logs each failure; ErrorHandler is left for
			// metrics and alerts.
			ErrorHandler: asynq.ErrorHandlerFunc(func(context.Context, *asynq.Task, error) {
				// failedTasks.Inc()
			}),
		},
	)

	h, err := task.NewHandler(
		"email.welcome",
		func(ctx context.Context, _ task.Task, _ *welcomeEmail) error {
			info, _ := task.ExecutionInfoFromContext(ctx)
			_ = info.TaskID() // asynq's task ID; task.ID() is empty here
			return nil
		},
		task.WithDecodeCodec(task.JSONCodec),
		task.WithMiddleware(
			task.Logging(logger), // before Recover, so it logs panics too
			task.Recover(),
		),
	)
	if err != nil {
		panic(err)
	}
	if err := worker.Register(h); err != nil {
		panic(err)
	}

	// Supervise the worker as a lifecycle.Service: Start fails when Redis
	// does not answer, and Shutdown drains running tasks.
	group := lifecycle.NewGroup()
	if err := group.Add("asynq-worker", worker); err != nil {
		panic(err)
	}
	_ = group.Run(context.Background()) // blocks until a signal ends its ctx
}

// ExampleNewRedisScheduler composes a Scheduler in runtime code; application
// code supplies the Periodic. Run one scheduler per deployment. It needs
// Redis, so it is compiled but not run.
func ExampleNewRedisScheduler() {
	scheduler := taskasynq.NewRedisScheduler(asynq.RedisClientOpt{Addr: "localhost:6379"}, &asynq.SchedulerOpts{})

	t, err := task.NewJSON(task.Definition{Kind: "reports.daily", Queue: "reports"}, struct{}{})
	if err != nil {
		panic(err)
	}
	schedule, err := task.CronSchedule("0 2 * * *", task.WithLocation("UTC"))
	if err != nil {
		panic(err)
	}
	periodic, err := task.NewPeriodic("reports.daily", schedule, t, task.WithUnique(23*time.Hour))
	if err != nil {
		panic(err)
	}
	if err := scheduler.RegisterPeriodic(periodic); err != nil {
		panic(err)
	}

	// Start and Shutdown it like the Worker, such as with lifecycle.Group.Add.
	if err := scheduler.Start(context.Background()); err != nil {
		panic(err)
	}
	defer func() { _ = scheduler.Shutdown(context.Background()) }()
}
