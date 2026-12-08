package asynq

import (
	"context"
	"errors"
	"testing"

	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

// Intent: HandlerRouter should adapt an asynq task into a component task and
// invoke the handler registered for that exact task kind.
func TestHandlerRouterProcessTaskDispatchesRegisteredHandler(t *testing.T) {
	router := NewHandlerRouter()
	var seen task.Task
	err := router.Register(task.NewRawHandler("document.review.v1", func(_ context.Context, tk task.Task) error {
		seen = tk
		return nil
	}))
	if err != nil {
		t.Fatalf("Register: %v", err)
	}

	err = router.ProcessTask(t.Context(), hibiken.NewTaskWithHeaders("document.review.v1", []byte(`{"id":"doc-1"}`), map[string]string{
		"trace-id": "trace-1",
	}))

	if err != nil {
		t.Fatalf("ProcessTask: %v", err)
	}
	if seen.Kind() != task.Kind("document.review.v1") {
		t.Fatalf("seen kind = %q", seen.Kind())
	}
	if string(seen.Payload()) != `{"id":"doc-1"}` {
		t.Fatalf("seen payload = %s", seen.Payload())
	}
	if seen.Headers()["trace-id"] != "trace-1" {
		t.Fatalf("trace header = %q", seen.Headers()["trace-id"])
	}
}

// Intent: HandlerRouter should expose asynq worker metadata through the
// component execution context so middleware and handlers can observe retry
// attempts without depending on asynq.
func TestHandlerRouterProcessTaskAddsExecutionInfo(t *testing.T) {
	router := newHandlerRouter(executionMetadataSource{
		taskID: func(context.Context) (string, bool) {
			return "provider-task-1", true
		},
		queueName: func(context.Context) (string, bool) {
			return "reconcile", true
		},
		retryCount: func(context.Context) (int, bool) {
			return 2, true
		},
		maxRetry: func(context.Context) (int, bool) {
			return 5, true
		},
	})
	var seen task.ExecutionInfo
	var seenTask task.Task
	var found bool
	if err := router.Register(task.NewRawHandler("document.review.v1", func(ctx context.Context, tk task.Task) error {
		seen, found = task.ExecutionInfoFromContext(ctx)
		seenTask = tk
		return nil
	})); err != nil {
		t.Fatalf("Register: %v", err)
	}

	err := router.ProcessTask(t.Context(), hibiken.NewTask("document.review.v1", nil))

	if err != nil {
		t.Fatalf("ProcessTask: %v", err)
	}
	if !found {
		t.Fatal("execution info was not added to context")
	}
	if seen.TaskID() != "provider-task-1" {
		t.Fatalf("task id = %q", seen.TaskID())
	}
	if seen.Queue() != "reconcile" || seenTask.Queue() != "reconcile" {
		t.Fatalf("queue = (%q, %q), want reconcile", seen.Queue(), seenTask.Queue())
	}
	retryCount, ok := seen.RetryCount()
	if !ok || retryCount != 2 {
		t.Fatalf("retry count = %d, %t; want 2, true", retryCount, ok)
	}
	maxRetry, ok := seen.MaxRetry()
	if !ok || maxRetry != 5 {
		t.Fatalf("max retry = %d, %t; want 5, true", maxRetry, ok)
	}
}

// Intent: handler registration should reject invalid and duplicate task kinds
// so one task is never handled by ambiguous handlers.
func TestHandlerRouterRegisterValidation(t *testing.T) {
	router := NewHandlerRouter()
	if err := router.Register(nil); !errors.Is(err, task.ErrNilHandler) {
		t.Fatalf("nil handler error = %v", err)
	}
	if err := router.Register(task.NewRawHandler("", func(context.Context, task.Task) error { return nil })); !errors.Is(err, task.ErrEmptyKind) {
		t.Fatalf("empty kind error = %v", err)
	}
	if err := router.Register(task.NewRawHandler("document.review.v1", func(context.Context, task.Task) error { return nil })); err != nil {
		t.Fatalf("register first: %v", err)
	}
	if err := router.Register(task.NewRawHandler("document.review.v1", func(context.Context, task.Task) error { return nil })); !errors.Is(err, task.ErrDuplicateHandler) {
		t.Fatalf("duplicate error = %v", err)
	}
}

// Intent: task.ErrPermanent should be translated into asynq.SkipRetry so
// permanent handler errors survive the adapter boundary.
func TestHandlerRouterProcessTaskMapsPermanentError(t *testing.T) {
	router := NewHandlerRouter()
	if err := router.Register(task.NewRawHandler("document.review.v1", func(context.Context, task.Task) error {
		return task.ErrPermanent
	})); err != nil {
		t.Fatalf("Register: %v", err)
	}

	err := router.ProcessTask(t.Context(), hibiken.NewTask("document.review.v1", nil))

	if !errors.Is(err, task.ErrPermanent) {
		t.Fatalf("error = %v, want task.ErrPermanent", err)
	}
	if !errors.Is(err, hibiken.SkipRetry) {
		t.Fatalf("error = %v, want asynq.SkipRetry", err)
	}
}

// Intent: unregistered asynq task kinds should return the component unhandled
// error so callers can distinguish routing gaps from handler failures.
func TestHandlerRouterProcessTaskRejectsUnhandledKind(t *testing.T) {
	router := NewHandlerRouter()

	err := router.ProcessTask(t.Context(), hibiken.NewTask("missing.kind", nil))

	if !errors.Is(err, task.ErrUnhandledKind) {
		t.Fatalf("error = %v, want ErrUnhandledKind", err)
	}
}

func TestHandlerRouterNilContextAndReservedCodecHeader(t *testing.T) {
	router := NewHandlerRouter()
	var seenCodec string
	if err := router.Register(task.NewRawHandler("document.review.v1", func(_ context.Context, tk task.Task) error {
		seenCodec = tk.PayloadCodec()
		return nil
	})); err != nil {
		t.Fatalf("Register: %v", err)
	}

	// Nil ctx must not panic.
	if err := router.ProcessTask(nil, hibiken.NewTask("document.review.v1", nil)); err != nil { //nolint:staticcheck // testing nil context resilience
		t.Fatalf("ProcessTask(nil): %v", err)
	}

	// Caller-supplied PayloadCodecHeader must be stripped when task.PayloadCodec() is empty.
	tk, err := task.New(task.Definition{Kind: "document.review.v1"}, []byte("raw"), task.WithHeader(PayloadCodecHeader, "spoofed"))
	if err != nil {
		t.Fatalf("task.New: %v", err)
	}
	at, _, err := taskToAsynq(tk)
	if err != nil {
		t.Fatalf("taskToAsynq: %v", err)
	}
	if err := router.ProcessTask(t.Context(), at); err != nil {
		t.Fatalf("ProcessTask: %v", err)
	}
	if seenCodec != "" {
		t.Fatalf("seenCodec = %q, want empty", seenCodec)
	}
}
