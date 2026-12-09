package asynq

import (
	"context"
	"errors"
	"fmt"

	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

// HandlerRouter is the asynq.Handler inside Worker, for serving task
// handlers from an asynq.Server you start yourself. It is safe for concurrent
// use.
type HandlerRouter struct {
	router   *task.Router
	metadata executionMetadataSource
}

var (
	_ task.Registrar  = (*HandlerRouter)(nil)
	_ hibiken.Handler = (*HandlerRouter)(nil)
)

// NewHandlerRouter returns a HandlerRouter with no task handlers.
func NewHandlerRouter() *HandlerRouter {
	return newHandlerRouter(defaultExecutionMetadataSource())
}

func newHandlerRouter(metadata executionMetadataSource) *HandlerRouter {
	return &HandlerRouter{
		router:   task.NewRouter(),
		metadata: metadata,
	}
}

// Register adds handler for its task kind and returns the task.Router errors.
func (r *HandlerRouter) Register(handler task.Handler) error {
	return r.router.Register(handler)
}

// ProcessTask converts at, stores task.ExecutionInfo in ctx, and runs the
// task handler for its kind. It returns the task handler's error,
// task.ErrUnhandledKind, or ErrNilTask. See "Mapping" and
// "Processing outcomes".
func (r *HandlerRouter) ProcessTask(ctx context.Context, at *hibiken.Task) error {
	if ctx == nil {
		ctx = context.Background()
	}
	ctx = contextWithExecutionInfo(ctx, r.metadata)
	componentTask, err := taskFromAsynq(ctx, at)
	if err != nil {
		return err
	}
	err = r.router.Handle(ctx, componentTask)
	if err == nil {
		return nil
	}
	if errors.Is(err, task.ErrPermanent) {
		return fmt.Errorf("%w: %w", hibiken.SkipRetry, err)
	}
	return err
}

type executionMetadataSource struct {
	taskID     func(context.Context) (string, bool)
	queueName  func(context.Context) (string, bool)
	retryCount func(context.Context) (int, bool)
	maxRetry   func(context.Context) (int, bool)
}

func defaultExecutionMetadataSource() executionMetadataSource {
	return executionMetadataSource{
		taskID:     hibiken.GetTaskID,
		queueName:  hibiken.GetQueueName,
		retryCount: hibiken.GetRetryCount,
		maxRetry:   hibiken.GetMaxRetry,
	}
}

func contextWithExecutionInfo(ctx context.Context, source executionMetadataSource) context.Context {
	opts := make([]task.ExecutionInfoOption, 0, 4)
	if source.taskID != nil {
		if id, ok := source.taskID(ctx); ok {
			opts = append(opts, task.WithExecutionTaskID(id))
		}
	}
	if source.queueName != nil {
		if queue, ok := source.queueName(ctx); ok {
			opts = append(opts, task.WithExecutionQueue(queue))
		}
	}
	if source.retryCount != nil {
		if retryCount, ok := source.retryCount(ctx); ok {
			opts = append(opts, task.WithExecutionRetryCount(retryCount))
		}
	}
	if source.maxRetry != nil {
		if maxRetry, ok := source.maxRetry(ctx); ok {
			opts = append(opts, task.WithExecutionMaxRetry(maxRetry))
		}
	}
	if len(opts) != 0 {
		return task.ContextWithExecutionInfo(ctx, task.NewExecutionInfo(opts...))
	}
	return ctx
}
