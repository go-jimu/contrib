package asynq

import (
	"context"
	"fmt"
	"sync"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

type schedulerRuntime interface {
	Register(string, *hibiken.Task, ...hibiken.Option) (string, error)
	Start() error
	Shutdown()
}

// Scheduler adapts asynq periodic task scheduling to task.Periodic. It
// implements task.PeriodicRegistrar, lifecycle.Service, and lifecycle.Runner.
// Every running Scheduler enqueues on every fire; run one per deployment.
type Scheduler struct {
	runtime schedulerRuntime
	life    runtimeLifecycle

	mu      sync.Mutex
	entries map[string]string
}

var (
	_ task.PeriodicRegistrar = (*Scheduler)(nil)
	_ lifecycle.Service      = (*Scheduler)(nil)
	_ lifecycle.Runner       = (*Scheduler)(nil)
)

// NewScheduler wraps an asynq scheduler.
func NewScheduler(backend *hibiken.Scheduler) *Scheduler {
	var runtime schedulerRuntime
	if backend != nil {
		runtime = backend
	}
	return newScheduler(runtime)
}

// NewRedisScheduler constructs an asynq scheduler backed by Redis.
func NewRedisScheduler(conn hibiken.RedisConnOpt, opts *hibiken.SchedulerOpts) *Scheduler {
	return NewScheduler(hibiken.NewScheduler(conn, opts))
}

func newScheduler(runtime schedulerRuntime) *Scheduler {
	return &Scheduler{
		runtime: runtime,
		entries: make(map[string]string),
	}
}

// RegisterPeriodic registers one periodic task producer, before or after
// Start. It returns the error of periodic.Validate, ErrNilScheduler,
// task.ErrDuplicatePeriodic for a name already registered on this Scheduler,
// or the asynq registration error.
func (s *Scheduler) RegisterPeriodic(periodic task.Periodic) error {
	if err := periodic.Validate(); err != nil {
		return err
	}
	if s.runtime == nil {
		return ErrNilScheduler
	}

	spec, err := scheduleSpec(periodic.Schedule())
	if err != nil {
		return err
	}
	at, opts, err := taskToAsynqWithPolicy(periodic.Task(), periodic.EnqueuePolicy())
	if err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if _, ok := s.entries[periodic.Name()]; ok {
		return task.ErrDuplicatePeriodic
	}
	entryID, err := s.runtime.Register(spec, at, opts...)
	if err != nil {
		return err
	}
	s.entries[periodic.Name()] = entryID
	return nil
}

// Start starts the underlying asynq scheduler. It returns ctx.Err() if ctx is
// already done, ErrNilScheduler, lifecycle.ErrAlreadyRunning,
// lifecycle.ErrStopped, or the asynq startup error.
func (s *Scheduler) Start(ctx context.Context) error {
	if s.runtime == nil {
		return ErrNilScheduler
	}
	return s.life.start(ctx, s.runtime.Start)
}

// Shutdown stops the underlying asynq scheduler and waits for it to finish.
// It returns nil when it has stopped, ErrNilScheduler, or ctx.Err() if ctx
// ends first while asynq keeps stopping in the background. Shutdown is
// idempotent and drains both Start and Run modes.
func (s *Scheduler) Shutdown(ctx context.Context) error {
	if s.runtime == nil {
		return ErrNilScheduler
	}
	return s.life.shutdown(ctx, nil, s.runtime.Shutdown)
}

// Run starts the scheduler, blocks until Shutdown is called or ctx ends, then
// shuts it down and returns nil. It returns an error when the scheduler cannot
// start or is already running, and nil at once when Shutdown already ran or
// ctx is already done.
func (s *Scheduler) Run(ctx context.Context) error {
	if s.runtime == nil {
		return ErrNilScheduler
	}
	return s.life.run(ctx, s.runtime.Start, nil, s.runtime.Shutdown)
}

func scheduleSpec(schedule task.Schedule) (string, error) {
	if err := schedule.Validate(); err != nil {
		return "", err
	}
	switch schedule.Kind() {
	case task.ScheduleKindCron:
		if location := schedule.Location(); location != "" {
			return "CRON_TZ=" + location + " " + schedule.Spec(), nil
		}
		return schedule.Spec(), nil
	case task.ScheduleKindInterval:
		return fmt.Sprintf("@every %s", schedule.Interval()), nil
	default:
		return "", task.ErrEmptySchedule
	}
}
