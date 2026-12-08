package asynq

import (
	"context"

	"github.com/go-jimu/components/lifecycle"
	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

type workerRuntime interface {
	Ping() error
	Start(hibiken.Handler) error
	Stop()
	Shutdown()
}

// Worker processes asynq tasks with registered task handlers. It implements
// task.Registrar, lifecycle.Service, and asynq.Handler.
type Worker struct {
	runtime workerRuntime
	router  *HandlerRouter
	svc     service
}

var (
	_ task.Registrar    = (*Worker)(nil)
	_ lifecycle.Service = (*Worker)(nil)
	_ hibiken.Handler   = (*Worker)(nil)
)

// NewWorker wraps an asynq server, which Start and Shutdown control.
func NewWorker(backend *hibiken.Server) *Worker {
	var runtime workerRuntime
	if backend != nil {
		runtime = backend
	}
	return newWorker(runtime, NewHandlerRouter())
}

// NewRedisWorker creates an asynq server for conn and cfg and wraps it. See
// "Roles" for cfg.Queues and "Logging" for cfg.Logger and cfg.ErrorHandler.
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

// Register adds handler for its task kind. It returns the task.Router
// errors: ErrNilHandler, ErrEmptyKind, or ErrDuplicateHandler.
func (w *Worker) Register(handler task.Handler) error {
	return w.router.Register(handler)
}

// ProcessTask implements asynq.Handler; see HandlerRouter.ProcessTask.
func (w *Worker) ProcessTask(ctx context.Context, at *hibiken.Task) error {
	return w.router.ProcessTask(ctx, at)
}

// Start starts the asynq server and returns once it processes tasks, or
// returns ErrNilWorker. See "Lifecycle".
func (w *Worker) Start(ctx context.Context) error {
	if w.runtime == nil {
		return ErrNilWorker
	}
	return w.svc.startService(ctx, w.asBackend())
}

// Shutdown stops the asynq server, which returns unfinished tasks to their
// queue, or returns ErrNilWorker. See "Lifecycle".
func (w *Worker) Shutdown(ctx context.Context) error {
	if w.runtime == nil {
		return ErrNilWorker
	}
	return w.svc.shutdownService(ctx, w.asBackend())
}

func (w *Worker) asBackend() backend {
	return backend{
		ping:  w.runtime.Ping,
		start: func() error { return w.runtime.Start(w.router) },
		drain: func() {
			w.runtime.Stop()
			w.runtime.Shutdown()
		},
	}
}
