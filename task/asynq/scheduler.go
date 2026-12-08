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
	Ping() error
	Start() error
	Shutdown()
}

// Scheduler enqueues task.Periodic values through an asynq scheduler. It
// implements task.PeriodicRegistrar and lifecycle.Service. See "Roles".
type Scheduler struct {
	runtime schedulerRuntime
	svc     service

	mu      sync.Mutex
	entries map[string]string
}

var (
	_ task.PeriodicRegistrar = (*Scheduler)(nil)
	_ lifecycle.Service      = (*Scheduler)(nil)
)

// NewScheduler wraps an asynq scheduler.
func NewScheduler(backend *hibiken.Scheduler) *Scheduler {
	var runtime schedulerRuntime
	if backend != nil {
		runtime = backend
	}
	return newScheduler(runtime)
}

// NewRedisScheduler creates an asynq scheduler for conn and opts, nil
// meaning asynq's defaults, and wraps it.
func NewRedisScheduler(conn hibiken.RedisConnOpt, opts *hibiken.SchedulerOpts) *Scheduler {
	return NewScheduler(hibiken.NewScheduler(conn, opts))
}

func newScheduler(runtime schedulerRuntime) *Scheduler {
	return &Scheduler{
		runtime: runtime,
		entries: make(map[string]string),
	}
}

// RegisterPeriodic registers periodic. It returns the error of
// periodic.Validate, ErrNilScheduler, task.ErrDuplicatePeriodic for a name
// already registered on this Scheduler, or the asynq registration error.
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

// Start starts the asynq scheduler, or returns ErrNilScheduler. See
// "Lifecycle".
func (s *Scheduler) Start(ctx context.Context) error {
	if s.runtime == nil {
		return ErrNilScheduler
	}
	return s.svc.startService(ctx, s.asBackend())
}

// Shutdown stops the asynq scheduler, or returns ErrNilScheduler. See
// "Lifecycle".
func (s *Scheduler) Shutdown(ctx context.Context) error {
	if s.runtime == nil {
		return ErrNilScheduler
	}
	return s.svc.shutdownService(ctx, s.asBackend())
}

func (s *Scheduler) asBackend() backend {
	return backend{ping: s.runtime.Ping, start: s.runtime.Start, drain: s.runtime.Shutdown}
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
