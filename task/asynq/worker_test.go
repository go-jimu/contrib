package asynq

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

// Intent: a lifecycle.Group supervises a Worker as a Service: Start starts
// the asynq server with the Worker's router, and Shutdown stops fetching and
// drains it once, however often it is called.
func TestWorkerInGroupStartsAndDrainsOnce(t *testing.T) {
	fake := &fakeWorkerRuntime{}
	worker := newWorker(fake, NewHandlerRouter())
	if err := worker.Register(task.NewRawHandler("document.review.v1", func(context.Context, task.Task) error {
		return nil
	})); err != nil {
		t.Fatalf("Register: %v", err)
	}

	group := lifecycle.NewGroup(lifecycle.WithShutdownTimeout(5 * time.Second))
	if err := group.Add("asynq-worker", worker); err != nil {
		t.Fatalf("Add: %v", err)
	}
	if err := group.Start(t.Context()); err != nil {
		t.Fatalf("group.Start: %v", err)
	}
	if !fake.started.Load() || fake.handler == nil {
		t.Fatalf("started = %v, handler = %v after Start; want the server started with a handler", fake.started.Load(), fake.handler)
	}
	if err := group.Shutdown(t.Context()); err != nil {
		t.Fatalf("group.Shutdown: %v", err)
	}
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if !fake.stopped.Load() || fake.shutdownCalls.Load() != 1 {
		t.Fatalf("stopped = %v, shutdown calls = %d; want stopped and one shutdown", fake.stopped.Load(), fake.shutdownCalls.Load())
	}
}

// Intent: Start and Shutdown follow the lifecycle states: a second Start is
// ErrAlreadyRunning, Shutdown is idempotent, and Start after Shutdown is
// ErrStopped.
func TestWorkerLifecycleStates(t *testing.T) {
	fake := &fakeWorkerRuntime{}
	worker := newWorker(fake, NewHandlerRouter())

	if err := worker.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}
	if err := worker.Start(t.Context()); !errors.Is(err, lifecycle.ErrAlreadyRunning) {
		t.Fatalf("second Start = %v, want ErrAlreadyRunning", err)
	}
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if err := worker.Start(t.Context()); !errors.Is(err, lifecycle.ErrStopped) {
		t.Fatalf("Start after Shutdown = %v, want ErrStopped", err)
	}
	if fake.shutdownCalls.Load() != 1 {
		t.Fatalf("shutdown calls = %d, want 1", fake.shutdownCalls.Load())
	}
}

// Intent: Shutdown before Start returns nil without touching the server, and
// keeps it from starting later.
func TestWorkerShutdownBeforeStart(t *testing.T) {
	fake := &fakeWorkerRuntime{}
	worker := newWorker(fake, NewHandlerRouter())
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
	if err := worker.Start(t.Context()); !errors.Is(err, lifecycle.ErrStopped) {
		t.Fatalf("Start after Shutdown = %v, want ErrStopped", err)
	}
	if fake.started.Load() || fake.stopped.Load() || fake.shutdownCalls.Load() != 0 {
		t.Fatal("Shutdown before Start touched the asynq server")
	}
}

// Intent: Start fails, before starting the server, when Redis does not
// answer or ctx has ended, so a supervisor's startup fails; a failed Start
// may be retried.
func TestWorkerStartFailures(t *testing.T) {
	cause := errors.New("dial tcp: connection refused")
	fake := &fakeWorkerRuntime{pingErr: cause}
	worker := newWorker(fake, NewHandlerRouter())
	if err := worker.Start(t.Context()); !errors.Is(err, ErrUnreachable) || !errors.Is(err, cause) {
		t.Fatalf("Start with Redis down = %v, want ErrUnreachable wrapping the cause", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := worker.Start(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Start(canceled) = %v, want context.Canceled", err)
	}
	if fake.started.Load() {
		t.Fatal("asynq server started after a failed Start")
	}

	fake.pingErr = nil
	if err := worker.Start(t.Context()); err != nil {
		t.Fatalf("Start after failed Starts = %v, want nil", err)
	}
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}

// Intent: a ping that hangs does not hold Start past its ctx, nor hold up a
// concurrent Shutdown.
func TestWorkerStartHonorsCtxWhenPingHangs(t *testing.T) {
	release := make(chan struct{})
	defer close(release)
	fake := &fakeWorkerRuntime{pingHook: func() { <-release }}
	worker := newWorker(fake, NewHandlerRouter())

	ctx, cancel := context.WithTimeout(t.Context(), 50*time.Millisecond)
	defer cancel()
	startErr := make(chan error, 1)
	go func() { startErr <- worker.Start(ctx) }()
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown during the ping = %v, want nil", err)
	}
	select {
	case err := <-startErr:
		if !errors.Is(err, context.DeadlineExceeded) && !errors.Is(err, lifecycle.ErrStopped) {
			t.Fatalf("Start = %v, want its ctx's error or ErrStopped", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Start did not return after its ctx ended")
	}
	if fake.started.Load() {
		t.Fatal("asynq server started after Shutdown")
	}
}

// Intent: Worker should fail clearly when no asynq worker runtime is configured.
func TestWorkerRejectsNilRuntime(t *testing.T) {
	worker := NewWorker(nil)
	if err := worker.Start(t.Context()); !errors.Is(err, ErrNilWorker) {
		t.Fatalf("Start error = %v, want ErrNilWorker", err)
	}
	if err := worker.Shutdown(t.Context()); !errors.Is(err, ErrNilWorker) {
		t.Fatalf("Shutdown error = %v, want ErrNilWorker", err)
	}
}

type fakeWorkerRuntime struct {
	started       atomic.Bool
	stopped       atomic.Bool
	shutdownCalls atomic.Int32
	handler       hibiken.Handler
	err           error
	pingErr       error
	pingHook      func()
}

func (f *fakeWorkerRuntime) Ping() error {
	if f.pingHook != nil {
		f.pingHook()
	}
	return f.pingErr
}

func (f *fakeWorkerRuntime) Start(handler hibiken.Handler) error {
	if f.err != nil {
		return f.err
	}
	f.started.Store(true)
	f.handler = handler
	return nil
}

func (f *fakeWorkerRuntime) Stop() {
	f.stopped.Store(true)
}

func (f *fakeWorkerRuntime) Shutdown() {
	f.shutdownCalls.Add(1)
}

type blockingStopRuntime struct {
	fakeWorkerRuntime
	stopRelease chan struct{}
}

func (b *blockingStopRuntime) Stop() {
	b.stopped.Store(true)
	<-b.stopRelease
}

func TestWorkerShutdownHonorsCtxWhenStopBlocks(t *testing.T) {
	rt := &blockingStopRuntime{stopRelease: make(chan struct{})}
	w := newWorker(rt, NewHandlerRouter())
	if err := w.Start(t.Context()); err != nil {
		t.Fatalf("Start: %v", err)
	}

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Shutdown(canceled); !errors.Is(err, context.Canceled) {
		t.Fatalf("Shutdown(canceled) = %v, want context.Canceled", err)
	}
	close(rt.stopRelease)
	if err := w.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown = %v, want nil", err)
	}
}
