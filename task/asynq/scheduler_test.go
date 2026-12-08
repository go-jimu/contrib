package asynq

import (
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

// Intent: Scheduler should adapt a component periodic task into an asynq
// scheduler registration while preserving task envelope and enqueue policy.
func TestSchedulerRegisterPeriodicMapsTaskAndPolicy(t *testing.T) {
	fake := &fakeSchedulerRuntime{}
	scheduler := newScheduler(fake)
	tk, err := task.New(
		task.Definition{Kind: "billing.generate_invoices.v1", Queue: "billing"},
		[]byte(`{"date":"2026-05-29"}`),
		task.WithHeader("trace-id", "trace-1"),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	schedule, err := task.CronSchedule("0 2 * * *", task.WithLocation("Asia/Shanghai"))
	if err != nil {
		t.Fatalf("CronSchedule: %v", err)
	}
	periodic, err := task.NewPeriodic(
		"billing.daily_invoices",
		schedule,
		tk,
		task.WithUnique(25*time.Hour),
		task.WithMaxRetry(3),
	)
	if err != nil {
		t.Fatalf("NewPeriodic: %v", err)
	}

	err = scheduler.RegisterPeriodic(periodic)

	if err != nil {
		t.Fatalf("RegisterPeriodic: %v", err)
	}
	if len(fake.registrations) != 1 {
		t.Fatalf("registrations = %d, want 1", len(fake.registrations))
	}
	got := fake.registrations[0]
	if got.spec != "CRON_TZ=Asia/Shanghai 0 2 * * *" {
		t.Fatalf("spec = %q", got.spec)
	}
	if got.task.Type() != "billing.generate_invoices.v1" {
		t.Fatalf("type = %q", got.task.Type())
	}
	if string(got.task.Payload()) != `{"date":"2026-05-29"}` {
		t.Fatalf("payload = %s", got.task.Payload())
	}
	if got.task.Headers()["trace-id"] != "trace-1" {
		t.Fatalf("headers = %#v", got.task.Headers())
	}

	values := optionValues(got.opts)
	if values[hibiken.QueueOpt] != "billing" {
		t.Fatalf("queue option = %#v", values[hibiken.QueueOpt])
	}
	if _, ok := values[hibiken.TaskIDOpt]; ok {
		t.Fatalf("periodic task has a task id option: %#v", values[hibiken.TaskIDOpt])
	}
	if values[hibiken.UniqueOpt] != 25*time.Hour {
		t.Fatalf("unique option = %#v", values[hibiken.UniqueOpt])
	}
	if values[hibiken.MaxRetryOpt] != 3 {
		t.Fatalf("max retry option = %#v", values[hibiken.MaxRetryOpt])
	}
}

// Intent: Interval schedules should map to asynq's supported @every syntax
// instead of requiring application code to know provider cron extensions.
func TestSchedulerRegisterPeriodicMapsInterval(t *testing.T) {
	fake := &fakeSchedulerRuntime{}
	scheduler := newScheduler(fake)
	tk, err := task.New(task.Definition{Kind: "document.reconcile.v1"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	schedule, err := task.IntervalSchedule(15 * time.Minute)
	if err != nil {
		t.Fatalf("IntervalSchedule: %v", err)
	}
	periodic, err := task.NewPeriodic("document.reconcile", schedule, tk)
	if err != nil {
		t.Fatalf("NewPeriodic: %v", err)
	}

	err = scheduler.RegisterPeriodic(periodic)

	if err != nil {
		t.Fatalf("RegisterPeriodic: %v", err)
	}
	if fake.registrations[0].spec != "@every 15m0s" {
		t.Fatalf("spec = %q", fake.registrations[0].spec)
	}
}

// Intent: The asynq adapter should rely on the component contract to reject
// periodic schedules and policies that do not have stable repeated-enqueue
// semantics before any provider registration happens.
func TestSchedulerPeriodicContractRejectsUnsupportedOptions(t *testing.T) {
	tk, err := task.New(task.Definition{Kind: "document.reconcile.v1"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	if _, err := task.IntervalSchedule(time.Minute, task.WithLocation("Asia/Shanghai")); !errors.Is(err, task.ErrInvalidScheduleOption) {
		t.Fatalf("interval location error = %v, want ErrInvalidScheduleOption", err)
	}

	schedule, err := task.IntervalSchedule(time.Minute)
	if err != nil {
		t.Fatalf("IntervalSchedule: %v", err)
	}
	if _, err := task.NewPeriodic(
		"document.reconcile",
		schedule,
		tk,
		task.WithProcessAt(time.Now().Add(time.Minute)),
	); !errors.Is(err, task.ErrInvalidPeriodicPolicy) {
		t.Fatalf("process-at error = %v, want ErrInvalidPeriodicPolicy", err)
	}
	if _, err := task.NewPeriodic(
		"document.reconcile",
		schedule,
		tk,
		task.WithDeadline(time.Now().Add(time.Minute)),
	); !errors.Is(err, task.ErrInvalidPeriodicPolicy) {
		t.Fatalf("deadline error = %v, want ErrInvalidPeriodicPolicy", err)
	}
}

// Intent: Scheduler registration should fail clearly for duplicate semantic
// jobs within one scheduler instance or missing runtime instead of creating
// ambiguous periodic producers.
func TestSchedulerRegisterPeriodicRejectsDuplicateAndNilRuntime(t *testing.T) {
	fake := &fakeSchedulerRuntime{}
	scheduler := newScheduler(fake)
	tk, err := task.New(task.Definition{Kind: "document.reconcile.v1"}, nil)
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	schedule, err := task.IntervalSchedule(time.Minute)
	if err != nil {
		t.Fatalf("IntervalSchedule: %v", err)
	}
	periodic, err := task.NewPeriodic("document.reconcile", schedule, tk)
	if err != nil {
		t.Fatalf("NewPeriodic: %v", err)
	}

	if err := scheduler.RegisterPeriodic(periodic); err != nil {
		t.Fatalf("RegisterPeriodic first: %v", err)
	}
	if err := scheduler.RegisterPeriodic(periodic); !errors.Is(err, task.ErrDuplicatePeriodic) {
		t.Fatalf("duplicate error = %v, want ErrDuplicatePeriodic", err)
	}
	if err := newScheduler(nil).RegisterPeriodic(periodic); !errors.Is(err, ErrNilScheduler) {
		t.Fatalf("nil runtime error = %v, want ErrNilScheduler", err)
	}
}

// Intent: a lifecycle.Group supervises a Scheduler as a Service: Start
// starts the asynq scheduler, Shutdown stops it once however often it is
// called, and Start after Shutdown is ErrStopped.
func TestSchedulerLifecycle(t *testing.T) {
	fake := &fakeSchedulerRuntime{}
	scheduler := newScheduler(fake)

	group := lifecycle.NewGroup(lifecycle.WithShutdownTimeout(5 * time.Second))
	if err := group.Add("asynq-scheduler", scheduler); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := group.Start(t.Context()); err != nil {
		t.Fatalf("group.Start: %v", err)
	}
	if !fake.started.Load() {
		t.Fatal("scheduler runtime was not started")
	}
	if err := scheduler.Start(t.Context()); !errors.Is(err, lifecycle.ErrAlreadyRunning) {
		t.Fatalf("second Start = %v, want ErrAlreadyRunning", err)
	}
	if err := group.Shutdown(t.Context()); err != nil {
		t.Fatalf("group.Shutdown: %v", err)
	}
	if err := scheduler.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if err := scheduler.Start(t.Context()); !errors.Is(err, lifecycle.ErrStopped) {
		t.Fatalf("Start after Shutdown = %v, want ErrStopped", err)
	}
	if fake.shutdownCalls.Load() != 1 {
		t.Fatalf("shutdown calls = %d, want 1", fake.shutdownCalls.Load())
	}
}

// Intent: Start fails before starting the scheduler when Redis does not
// answer, and may be retried.
func TestSchedulerStartFailsWhenRedisUnreachable(t *testing.T) {
	cause := errors.New("dial tcp: connection refused")
	fake := &fakeSchedulerRuntime{pingErr: cause}
	scheduler := newScheduler(fake)
	if err := scheduler.Start(t.Context()); !errors.Is(err, ErrUnreachable) || !errors.Is(err, cause) {
		t.Fatalf("Start = %v, want ErrUnreachable wrapping the cause", err)
	}
	if fake.started.Load() {
		t.Fatal("scheduler started with Redis down")
	}
	fake.pingErr = nil
	if err := scheduler.Start(t.Context()); err != nil {
		t.Fatalf("Start after a failed Start = %v, want nil", err)
	}
	if err := scheduler.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := newScheduler(nil).Start(t.Context()); !errors.Is(err, ErrNilScheduler) {
		t.Fatalf("nil runtime Start = %v, want ErrNilScheduler", err)
	}
}

type fakeSchedulerRegistration struct {
	spec string
	task *hibiken.Task
	opts []hibiken.Option
}

type fakeSchedulerRuntime struct {
	registrations []fakeSchedulerRegistration
	started       atomic.Bool
	shutdownCalls atomic.Int32
	err           error
	pingErr       error
}

func (f *fakeSchedulerRuntime) Ping() error { return f.pingErr }

func (f *fakeSchedulerRuntime) Register(spec string, at *hibiken.Task, opts ...hibiken.Option) (string, error) {
	f.registrations = append(f.registrations, fakeSchedulerRegistration{
		spec: spec,
		task: at,
		opts: append([]hibiken.Option(nil), opts...),
	})
	return "entry-1", f.err
}

func (f *fakeSchedulerRuntime) Start() error {
	f.started.Store(true)
	return nil
}

func (f *fakeSchedulerRuntime) Shutdown() {
	f.shutdownCalls.Add(1)
}
