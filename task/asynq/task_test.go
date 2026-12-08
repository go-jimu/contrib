package asynq

import (
	"errors"
	"reflect"
	"testing"
	"time"

	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

// Intent: converting a component task to asynq should preserve the envelope
// fields as asynq task data and enqueue options.
func TestTaskToAsynqMapsEnvelopeAndOptions(t *testing.T) {
	processAt := time.Date(2026, 5, 28, 12, 0, 0, 0, time.UTC)
	deadline := processAt.Add(time.Minute)
	tk, err := task.New(
		task.Definition{Kind: "document.review.v1", Queue: "critical"},
		[]byte(`{"id":"doc-1"}`),
		task.WithID("doc-1"),
		task.WithHeader("trace-id", "trace-1"),
	)
	if err != nil {
		t.Fatalf("New: %v", err)
	}

	asynqTask, opts, err := taskToAsynq(tk,
		task.WithDelay(30*time.Second),
		task.WithProcessAt(processAt),
		task.WithMaxRetry(0),
		task.WithTimeout(5*time.Second),
		task.WithDeadline(deadline),
		task.WithUnique(10*time.Minute),
	)

	if err != nil {
		t.Fatalf("taskToAsynq: %v", err)
	}
	if asynqTask.Type() != "document.review.v1" {
		t.Fatalf("type = %q", asynqTask.Type())
	}
	if string(asynqTask.Payload()) != `{"id":"doc-1"}` {
		t.Fatalf("payload = %s", asynqTask.Payload())
	}
	if got := asynqTask.Headers(); !reflect.DeepEqual(got, map[string]string{"trace-id": "trace-1"}) {
		t.Fatalf("headers = %#v", got)
	}

	values := optionValues(opts)
	if values[hibiken.QueueOpt] != "critical" {
		t.Fatalf("queue option = %#v", values[hibiken.QueueOpt])
	}
	if values[hibiken.TaskIDOpt] != "doc-1" {
		t.Fatalf("task id option = %#v", values[hibiken.TaskIDOpt])
	}
	if values[hibiken.ProcessInOpt] != 30*time.Second {
		t.Fatalf("process in option = %#v", values[hibiken.ProcessInOpt])
	}
	if values[hibiken.ProcessAtOpt] != processAt {
		t.Fatalf("process at option = %#v", values[hibiken.ProcessAtOpt])
	}
	if values[hibiken.MaxRetryOpt] != 0 {
		t.Fatalf("max retry option = %#v", values[hibiken.MaxRetryOpt])
	}
	if values[hibiken.TimeoutOpt] != 5*time.Second {
		t.Fatalf("timeout option = %#v", values[hibiken.TimeoutOpt])
	}
	if values[hibiken.DeadlineOpt] != deadline {
		t.Fatalf("deadline option = %#v", values[hibiken.DeadlineOpt])
	}
	if values[hibiken.UniqueOpt] != 10*time.Minute {
		t.Fatalf("unique option = %#v", values[hibiken.UniqueOpt])
	}
}

// Intent: converting an asynq task should rebuild the component task envelope
// that registered handlers expect.
func TestTaskFromAsynqMapsEnvelope(t *testing.T) {
	asynqTask := hibiken.NewTaskWithHeaders("document.review.v1", []byte(`{"id":"doc-1"}`), map[string]string{
		"trace-id": "trace-1",
	})

	tk, err := taskFromAsynq(t.Context(), asynqTask)

	if err != nil {
		t.Fatalf("taskFromAsynq: %v", err)
	}
	if tk.Kind() != task.Kind("document.review.v1") {
		t.Fatalf("kind = %q", tk.Kind())
	}
	if string(tk.Payload()) != `{"id":"doc-1"}` {
		t.Fatalf("payload = %s", tk.Payload())
	}
	if got := tk.Headers(); !reflect.DeepEqual(got, map[string]string{"trace-id": "trace-1"}) {
		t.Fatalf("headers = %#v", got)
	}
}

// Intent: nil asynq tasks should fail clearly before handler code receives an
// invalid component task.
func TestTaskFromAsynqRejectsNilTask(t *testing.T) {
	tk, err := taskFromAsynq(t.Context(), nil)

	if !errors.Is(err, ErrNilTask) {
		t.Fatalf("error = %v, want ErrNilTask", err)
	}
	if tk.Kind() != "" {
		t.Fatalf("task = %#v, want zero value", tk)
	}
}

func optionValues(opts []hibiken.Option) map[hibiken.OptionType]any {
	values := make(map[hibiken.OptionType]any, len(opts))
	for _, opt := range opts {
		values[opt.Type()] = opt.Value()
	}
	return values
}

// Intent: the payload codec survives the trip through asynq, so a worker can
// decode with SchemaRegistry.Decode, and the reserved header stays out of the
// headers handlers see.
func TestTaskPayloadCodecRoundTrip(t *testing.T) {
	type review struct {
		ID string `json:"id"`
	}
	def := task.Definition{Kind: "document.review.v1"}
	registry := task.NewSchemaRegistry()
	if err := task.RegisterSchema[review](registry, def); err != nil {
		t.Fatalf("RegisterSchema: %v", err)
	}
	produced, err := registry.NewJSON(review{ID: "doc-1"}, task.WithHeader("trace-id", "trace-1"))
	if err != nil {
		t.Fatalf("NewJSON: %v", err)
	}

	asynqTask, _, err := taskToAsynq(produced)
	if err != nil {
		t.Fatalf("taskToAsynq: %v", err)
	}
	consumed, err := taskFromAsynq(t.Context(), asynqTask)
	if err != nil {
		t.Fatalf("taskFromAsynq: %v", err)
	}

	if consumed.PayloadCodec() != task.JSONCodec {
		t.Fatalf("payload codec = %q, want %q", consumed.PayloadCodec(), task.JSONCodec)
	}
	payload, err := registry.Decode(consumed)
	if err != nil {
		t.Fatalf("Decode: %v", err)
	}
	if got := payload.(*review).ID; got != "doc-1" {
		t.Fatalf("decoded id = %q", got)
	}
	if got := consumed.Headers(); !reflect.DeepEqual(got, map[string]string{"trace-id": "trace-1"}) {
		t.Fatalf("headers = %#v", got)
	}
	if asynqTask.Headers()[PayloadCodecHeader] != task.JSONCodec {
		t.Fatalf("asynq headers = %#v, want the codec header kept", asynqTask.Headers())
	}
}
