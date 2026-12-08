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

// Intent: Worker should expose component registration and runner capabilities
// while delegating lifecycle mechanics to the underlying asynq runtime.
func TestWorkerRunStartsAndShutsDownWithContext(t *testing.T) {
	fake := &fakeWorkerRuntime{startedCh: make(chan struct{})}
	worker := newWorker(fake, NewHandlerRouter())
	if err := worker.Register(task.NewRawHandler("document.review.v1", func(context.Context, task.Task) error {
		return nil
	})); err != nil {
		t.Fatalf("Register: %v", err)
	}
	ctx, cancel := context.WithCancel(t.Context())

	errCh := make(chan error, 1)
	go func() {
		errCh <- worker.Run(ctx)
	}()

	<-fake.startedCh
	cancel()
	if err := <-errCh; err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if !fake.started.Load() {
		t.Fatal("asynq worker runtime was not started")
	}
	if !fake.stopped.Load() {
		t.Fatal("asynq worker runtime was not stopped")
	}
	if fake.shutdownCalls.Load() != 1 {
		t.Fatalf("asynq worker shutdown calls = %d, want 1", fake.shutdownCalls.Load())
	}
	if fake.handler == nil {
		t.Fatal("asynq handler was not supplied")
	}
}

// Intent: Shutdown should gracefully drain a Worker started via Run, as
// required by lifecycle.Runner and lifecycle.Group.AddRunner.
func TestWorkerShutdownDrainsRunAndIsIdempotent(t *testing.T) {
	fake := &fakeWorkerRuntime{startedCh: make(chan struct{})}
	worker := newWorker(fake, NewHandlerRouter())

	group := lifecycle.NewGroup(lifecycle.WithShutdownTimeout(5 * time.Second))
	if err := group.AddRunner("asynq-worker", worker); err != nil {
		t.Fatalf("AddRunner: %v", err)
	}
	if err := group.Start(t.Context()); err != nil {
		t.Fatalf("group.Start: %v", err)
	}
	<-fake.startedCh

	if err := group.Shutdown(t.Context()); err != nil {
		t.Fatalf("group.Shutdown: %v", err)
	}
	if err := worker.Shutdown(t.Context()); err != nil {
		t.Fatalf("second Shutdown: %v", err)
	}
	if fake.shutdownCalls.Load() != 1 {
		t.Fatalf("shutdown calls = %d, want 1", fake.shutdownCalls.Load())
	}
}

// Intent: Worker should expose a Start/Shutdown lifecycle so application
// runtime hooks and lifecycle.Group.Add can start workers and drain them
// without using Run, with idempotent Shutdown.
func TestWorkerLifecycleStartsAndShutsDown(t *testing.T) {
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

	if !fake.started.Load() {
		t.Fatal("asynq worker runtime was not started")
	}
	if !fake.stopped.Load() {
		t.Fatal("asynq worker runtime was not stopped before shutdown")
	}
	if fake.shutdownCalls.Load() != 1 {
		t.Fatalf("shutdown calls = %d, want 1", fake.shutdownCalls.Load())
	}
	if fake.handler == nil {
		t.Fatal("asynq handler was not supplied")
	}
}

// Intent: Runner cancellation is a normal shutdown signal. If the context is
// already canceled, Run should not start a worker only to return ctx.Err().
func TestWorkerRunAlreadyCanceledDoesNotStart(t *testing.T) {
	fake := &fakeWorkerRuntime{}
	worker := newWorker(fake, NewHandlerRouter())
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	err := worker.Run(ctx)

	if err != nil {
		t.Fatalf("Run error = %v, want nil", err)
	}
	if fake.started.Load() {
		t.Fatal("asynq worker runtime was started for an already canceled context")
	}
	if fake.shutdownCalls.Load() != 0 {
		t.Fatal("asynq worker runtime was shut down without being started")
	}
}

// Intent: Worker should fail clearly when no asynq worker runtime is configured.
func TestWorkerRunRejectsNilRuntime(t *testing.T) {
	worker := newWorker(nil, NewHandlerRouter())

	err := worker.Run(t.Context())

	if !errors.Is(err, ErrNilWorker) {
		t.Fatalf("error = %v, want ErrNilWorker", err)
	}
}

type fakeWorkerRuntime struct {
	started       atomic.Bool
	stopped       atomic.Bool
	shutdownCalls atomic.Int32
	handler       hibiken.Handler
	err           error
	startedCh     chan struct{}
}

func (f *fakeWorkerRuntime) Start(handler hibiken.Handler) error {
	f.started.Store(true)
	f.handler = handler
	if f.startedCh != nil {
		close(f.startedCh)
	}
	return f.err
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

func TestWorkerRunFailureDoesNotMarkStoppedAndCanceledRunChecksAlreadyRunning(t *testing.T) {
	rt := &fakeWorkerRuntime{err: errors.New("redis down")}
	w := newWorker(rt, NewHandlerRouter())
	if err := w.Run(t.Context()); err == nil {
		t.Fatal("Run with failing runtime succeeded, want error")
	}

	// After a failed Run, Start should still be allowed (not ErrStopped).
	rt.err = nil
	if err := w.Start(t.Context()); err != nil {
		t.Fatalf("Start after failed Run = %v, want nil", err)
	}

	// Calling Run with an already-canceled ctx while active must report ErrAlreadyRunning.
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	if err := w.Run(canceled); !errors.Is(err, lifecycle.ErrAlreadyRunning) {
		t.Fatalf("Run(canceled) while started = %v, want ErrAlreadyRunning", err)
	}
	if err := w.Shutdown(t.Context()); err != nil {
		t.Fatalf("Shutdown: %v", err)
	}
}
