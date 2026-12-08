package asynq

import (
	"context"
	"errors"
	"sync"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

type workerRuntime interface {
	Start(hibiken.Handler) error
	Shutdown()
}

type stopper interface {
	Stop()
}

// runtimeLifecycle coordinates lifecycle.Service (Start/Shutdown) and
// lifecycle.Runner (Run/Shutdown) around an asynq server or scheduler whose
// underlying Start is non-blocking and whose Shutdown blocks until drained.
type runtimeLifecycle struct {
	gate lifecycle.Gate

	mu         sync.Mutex
	started    bool
	viaRun     bool
	stopped    bool
	shutdownCh chan struct{}
}

func (l *runtimeLifecycle) start(ctx context.Context, startFn func() error) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	l.mu.Lock()
	defer l.mu.Unlock()
	if l.stopped || l.gate.Stopped() {
		return lifecycle.ErrStopped
	}
	if l.started || l.viaRun {
		return lifecycle.ErrAlreadyRunning
	}
	if err := startFn(); err != nil {
		return err
	}
	l.started = true
	return nil
}

func (l *runtimeLifecycle) shutdown(ctx context.Context, stopFn func(), shutdownFn func()) error {
	if ctx == nil {
		ctx = context.Background()
	}

	l.mu.Lock()
	l.stopped = true
	if l.viaRun {
		l.mu.Unlock()
		return l.gate.Shutdown(ctx)
	}
	if !l.started {
		l.mu.Unlock()
		return l.gate.Shutdown(ctx)
	}
	ch := l.shutdownCh
	if ch == nil {
		ch = make(chan struct{})
		l.shutdownCh = ch
		l.mu.Unlock()

		_ = l.gate.Shutdown(context.Background())
		go func() {
			defer close(ch)
			if stopFn != nil {
				stopFn()
			}
			shutdownFn()
		}()
	} else {
		l.mu.Unlock()
	}

	select {
	case <-ch:
		return nil
	default:
	}
	select {
	case <-ch:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (l *runtimeLifecycle) run(ctx context.Context, startFn func() error, stopFn func(), shutdownFn func()) error {
	if ctx == nil {
		ctx = context.Background()
	}

	l.mu.Lock()
	if l.started || l.viaRun {
		l.mu.Unlock()
		return lifecycle.ErrAlreadyRunning
	}
	if l.stopped || l.gate.Stopped() || ctx.Err() != nil {
		l.mu.Unlock()
		return nil
	}
	if err := startFn(); err != nil {
		l.mu.Unlock()
		return err
	}
	stopCtx, _, done, err := l.gate.Begin(ctx)
	if err != nil {
		l.mu.Unlock()
		if stopFn != nil {
			stopFn()
		}
		shutdownFn()
		if errors.Is(err, lifecycle.ErrStopped) {
			return nil
		}
		return err
	}
	l.viaRun = true
	l.mu.Unlock()

	defer func() {
		l.mu.Lock()
		l.viaRun = false
		l.stopped = true
		l.mu.Unlock()
		done()
	}()

	<-stopCtx.Done()
	if stopFn != nil {
		stopFn()
	}
	shutdownFn()
	return nil
}

// Worker processes asynq tasks with registered task handlers. It implements
// task.Registrar, lifecycle.Service, lifecycle.Runner, and asynq.Handler.
type Worker struct {
	runtime workerRuntime
	router  *HandlerRouter
	life    runtimeLifecycle
}

var (
	_ task.Registrar    = (*Worker)(nil)
	_ lifecycle.Service = (*Worker)(nil)
	_ lifecycle.Runner  = (*Worker)(nil)
	_ hibiken.Handler   = (*Worker)(nil)
)

// NewWorker wraps an asynq server, which Start, Run, and Shutdown control. It
// starts nothing.
func NewWorker(backend *hibiken.Server) *Worker {
	var runtime workerRuntime
	if backend != nil {
		runtime = backend
	}
	return newWorker(runtime, NewHandlerRouter())
}

// NewRedisWorker creates an asynq server for conn and cfg and wraps it. List
// every queue the worker should read in cfg.Queues, and set cfg.Logger and
// cfg.ErrorHandler as Logging in the package documentation describes.
func NewRedisWorker(conn hibiken.RedisConnOpt, cfg hibiken.Config) *Worker {
	return NewWorker(hibiken.NewServer(conn, cfg))
}

func newWorker(runtime workerRuntime, router *HandlerRouter) *Worker {
	if router == nil {
		router = NewHandlerRouter()
	}
	return &Worker{
		runtime: runtime,
		router:  router,
	}
}

// Register adds handler for its task kind, before or after Start. It returns
// the task.Router errors: ErrNilHandler, ErrEmptyKind, or ErrDuplicateHandler.
func (w *Worker) Register(handler task.Handler) error {
	return w.router.Register(handler)
}

// ProcessTask implements asynq.Handler; see HandlerRouter.ProcessTask.
func (w *Worker) ProcessTask(ctx context.Context, at *hibiken.Task) error {
	return w.router.ProcessTask(ctx, at)
}

// Start starts the asynq server and returns once it runs. It returns
// ctx.Err() if ctx is already done, ErrNilWorker, lifecycle.ErrAlreadyRunning,
// lifecycle.ErrStopped, or the asynq startup error.
func (w *Worker) Start(ctx context.Context) error {
	if w.runtime == nil {
		return ErrNilWorker
	}
	return w.life.start(ctx, func() error {
		return w.runtime.Start(w.router)
	})
}

// Shutdown stops fetching tasks and waits for running tasks up to the asynq
// ShutdownTimeout; asynq returns unfinished tasks to their queue. It returns
// nil when shutdown completes, ErrNilWorker, or ctx.Err() if ctx ends first
// while asynq keeps shutting down in the background. Shutdown is idempotent
// and drains both Start and Run modes.
func (w *Worker) Shutdown(ctx context.Context) error {
	if w.runtime == nil {
		return ErrNilWorker
	}
	return w.life.shutdown(ctx, w.stopFetching, w.runtime.Shutdown)
}

// Run starts the worker, blocks until Shutdown is called or ctx ends, then
// shuts it down and returns nil. It returns an error when the worker cannot
// start or is already running, and nil at once when Shutdown already ran or
// ctx is already done.
func (w *Worker) Run(ctx context.Context) error {
	if w.runtime == nil {
		return ErrNilWorker
	}
	return w.life.run(ctx, func() error {
		return w.runtime.Start(w.router)
	}, w.stopFetching, w.runtime.Shutdown)
}

func (w *Worker) stopFetching() {
	if s, ok := w.runtime.(stopper); ok {
		s.Stop()
	}
}
