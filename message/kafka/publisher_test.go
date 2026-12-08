package kafka

import (
	"context"
	"errors"
	"testing"

	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/retry"
	"github.com/twmb/franz-go/pkg/kgo"
)

type fakeProducerClient struct {
	records []*kgo.Record
	err     error
	errs    []error
}

func (f *fakeProducerClient) ProduceSync(_ context.Context, records ...*kgo.Record) kgo.ProduceResults {
	f.records = append(f.records, records...)
	err := f.err
	if len(f.errs) > 0 {
		err = f.errs[0]
		f.errs = f.errs[1:]
	}
	results := make(kgo.ProduceResults, len(records))
	for i, record := range records {
		results[i] = kgo.ProduceResult{Record: record, Err: err}
	}
	return results
}

// Intent: publishing a message should hand one fully mapped Kafka record to the producer.
func TestPublisherPublishProducesRecord(t *testing.T) {
	client := &fakeProducerClient{}
	publisher := newPublisher(client, defaultConfig())
	msg := newTestMessage(t, "order.payment.v1.OrderPaid")

	err := publisher.Publish(context.Background(), msg)

	if err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}
	if len(client.records) != 1 {
		t.Fatalf("produced records = %d, want 1", len(client.records))
	}
	record := client.records[0]
	if record.Topic != "order.payment.v1.OrderPaid" {
		t.Fatalf("topic = %q, want order.payment.v1.OrderPaid", record.Topic)
	}
	if string(record.Key) != "order-1" {
		t.Fatalf("key = %q, want order-1", record.Key)
	}
	if len(record.Value) == 0 {
		t.Fatal("value is empty, want protobuf bytes")
	}
	cfg := defaultConfig()
	if got := headerValue(record.Headers, cfg.headerNames.MessageID); got != "msg-1" {
		t.Fatalf("message id header = %q, want msg-1", got)
	}
	if got := headerValue(record.Headers, cfg.headerNames.MessageKind); got != "order.payment.v1.OrderPaid" {
		t.Fatalf("message kind header = %q, want order.payment.v1.OrderPaid", got)
	}
	if got := headerValue(record.Headers, "trace_id"); got != "trace-1" {
		t.Fatalf("trace header = %q, want trace-1", got)
	}
}

// Intent: producer failures must be returned unchanged so callers can apply their own retry policy.
func TestPublisherPublishReturnsProduceError(t *testing.T) {
	produceErr := errors.New("produce failed")
	client := &fakeProducerClient{err: produceErr}
	publisher := newPublisher(client, defaultConfig())

	err := publisher.Publish(context.Background(), newTestMessage(t, "order.payment.v1.OrderPaid"))

	if !errors.Is(err, produceErr) {
		t.Fatalf("Publish error = %v, want %v", err, produceErr)
	}
}

// Intent: constructing with a nil franz-go client should defer failure to Publish without panicking.
func TestNewPublisherRejectsNilClient(t *testing.T) {
	publisher := NewPublisher(nil)

	err := publisher.Publish(context.Background(), newTestMessage(t, "order.payment.v1.OrderPaid"))

	if !errors.Is(err, ErrNilClient) {
		t.Fatalf("Publish error = %v, want %v", err, ErrNilClient)
	}
}

// Intent: publishing must use the configured topic resolver before handing the record to the producer.
func TestPublisherPublishAppliesTopicResolverOption(t *testing.T) {
	client := &fakeProducerClient{}
	cfg := defaultConfig()
	WithTopicResolver(func(message.Message) (string, error) {
		return "payments", nil
	})(&cfg)
	publisher := newPublisher(client, cfg)

	err := publisher.Publish(context.Background(), newTestMessage(t, "order.payment.v1.OrderPaid"))
	if err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}
	if len(client.records) != 1 {
		t.Fatalf("produced records = %d, want 1", len(client.records))
	}
	if client.records[0].Topic != "payments" {
		t.Fatalf("topic = %q, want payments", client.records[0].Topic)
	}
}

// Intent: publisher retry should handle transient Kafka produce failures inside the adapter instead of forcing each application to wrap the publisher.
func TestPublisherPublishRetriesProduceFailures(t *testing.T) {
	produceErr := errors.New("produce failed")
	client := &fakeProducerClient{errs: []error{produceErr, nil}}
	cfg := defaultConfig()
	WithPublishRetry(2, retry.Constant(retry.ConstantConfig{}))(&cfg)
	publisher := newPublisher(client, cfg)

	err := publisher.Publish(context.Background(), newTestMessage(t, "order.payment.v1.OrderPaid"))

	if err != nil {
		t.Fatalf("Publish returned error: %v", err)
	}
	if len(client.records) != 2 {
		t.Fatalf("produce attempts = %d, want 2", len(client.records))
	}
}

// Intent: publisher retry should not retry deterministic local mapping failures such as missing topics.
func TestPublisherPublishDoesNotRetryRecordMappingError(t *testing.T) {
	client := &fakeProducerClient{}
	cfg := defaultConfig()
	WithTopicResolver(func(message.Message) (string, error) {
		return "", ErrNoTopic
	})(&cfg)
	WithPublishRetry(3, retry.Constant(retry.ConstantConfig{}))(&cfg)
	publisher := newPublisher(client, cfg)

	err := publisher.Publish(context.Background(), newTestMessage(t, "order.payment.v1.OrderPaid"))

	if !errors.Is(err, ErrNoTopic) {
		t.Fatalf("Publish error = %v, want %v", err, ErrNoTopic)
	}
	if len(client.records) != 0 {
		t.Fatalf("produce attempts = %d, want 0", len(client.records))
	}
}
