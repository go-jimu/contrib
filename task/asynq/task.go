package asynq

import (
	"context"
	"maps"

	"github.com/go-jimu/components/task"
	hibiken "github.com/hibiken/asynq"
)

// PayloadCodecHeader is the asynq task header that carries
// task.Task.PayloadCodec. It is reserved: the adapter sets it on enqueue and
// removes it from the headers handlers see.
const PayloadCodecHeader = "jimu-payload-codec"

func taskToAsynq(t task.Task, opts ...task.EnqueueOption) (*hibiken.Task, []hibiken.Option, error) {
	return taskToAsynqWithPolicy(t, task.NewEnqueueOptions(opts...))
}

func taskToAsynqWithPolicy(t task.Task, policy task.EnqueueOptions) (*hibiken.Task, []hibiken.Option, error) {
	if t.Kind() == "" {
		return nil, nil, task.ErrEmptyKind
	}

	headers := t.Headers()
	if codec := t.PayloadCodec(); codec != "" {
		if headers == nil {
			headers = make(map[string]string, 1)
		}
		headers[PayloadCodecHeader] = codec
	} else {
		delete(headers, PayloadCodecHeader)
	}
	asynqTask := hibiken.NewTaskWithHeaders(string(t.Kind()), t.Payload(), headers)
	return asynqTask, enqueueOptions(t, policy), nil
}

func taskFromAsynq(ctx context.Context, at *hibiken.Task) (task.Task, error) {
	if at == nil {
		return task.Task{}, ErrNilTask
	}

	// The task ID asynq reports is provider-assigned unless the producer set
	// one, so it reaches handlers through task.ExecutionInfo instead of
	// Task.ID, which is reserved for caller-assigned identities.
	headers := maps.Clone(at.Headers())
	codec := headers[PayloadCodecHeader]
	delete(headers, PayloadCodecHeader)
	options := []task.Option{
		task.WithHeaders(headers),
		task.WithPayloadCodec(codec),
	}

	queue := ""
	if info, ok := task.ExecutionInfoFromContext(ctx); ok && info.Queue() != "" {
		queue = info.Queue()
	} else if name, ok := hibiken.GetQueueName(ctx); ok {
		queue = name
	}

	return task.New(task.Definition{
		Kind:  task.Kind(at.Type()),
		Queue: queue,
	}, at.Payload(), options...)
}

func enqueueOptions(t task.Task, cfg task.EnqueueOptions) []hibiken.Option {
	options := make([]hibiken.Option, 0, 8)

	if t.Queue() != "" {
		options = append(options, hibiken.Queue(t.Queue()))
	}
	if t.ID() != "" {
		options = append(options, hibiken.TaskID(t.ID()))
	}
	if delay := cfg.Delay(); delay != 0 {
		options = append(options, hibiken.ProcessIn(delay))
	}
	if processAt := cfg.ProcessAt(); !processAt.IsZero() {
		options = append(options, hibiken.ProcessAt(processAt))
	}
	if maxRetry, ok := cfg.MaxRetry(); ok {
		options = append(options, hibiken.MaxRetry(maxRetry))
	}
	if timeout := cfg.Timeout(); timeout != 0 {
		options = append(options, hibiken.Timeout(timeout))
	}
	if deadline := cfg.Deadline(); !deadline.IsZero() {
		options = append(options, hibiken.Deadline(deadline))
	}
	if uniqueTTL := cfg.UniqueTTL(); uniqueTTL != 0 {
		options = append(options, hibiken.Unique(uniqueTTL))
	}

	return options
}
