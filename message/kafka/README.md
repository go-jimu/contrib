# Kafka Message

Kafka provider for `github.com/go-jimu/components/message`, built on
`github.com/twmb/franz-go`.

The contracts live in the package documentation, which `go doc -all
github.com/go-jimu/contrib/message/kafka` prints: choosing between `Consumer`
and `ShareConsumer`, runtime composition, the record mapping, the message
handler contract, Consumer failures and the `Recoverer`, offsets and
rebalances, share groups, shutdown, and error identities. This README walks
through complete programs; `example_test.go` runs the policy outcomes and
compiles the composition.

## Install

```sh
go get github.com/go-jimu/contrib/message/kafka@latest
```

## Publisher

Runtime code builds the publisher; application code receives it as a
`message.Publisher`.

```go
package main

import (
	"context"

	"github.com/go-jimu/components/message"
	ordersv1 "example.com/shop/gen/orders/v1" // your generated protobuf package
	"github.com/go-jimu/contrib/message/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
)

func publish(ctx context.Context) error {
	client, err := kafka.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.ProducerBatchCompression(kgo.ZstdCompression(), kgo.SnappyCompression()),
	)
	if err != nil {
		return err
	}
	defer client.Close()

	publisher := kafka.NewPublisher(client)

	payload := &ordersv1.OrderPaidV1{OrderId: "order-7"}
	msg, err := message.New(
		message.KindOf(payload), // "orders.v1.OrderPaidV1", also the topic
		payload,
		message.WithKey("order-7"),
		message.WithHeader("trace_id", "trace-1"),
	)
	if err != nil {
		return err
	}

	return publisher.Publish(ctx, msg)
}
```

`ordersv1.OrderPaidV1` stands for your own generated protobuf message. The
Kind, and so the default topic, is its protobuf full name.

## Consumer

```go
package main

import (
	"context"
	"fmt"
	"time"

	"github.com/go-jimu/components/message"
	ordersv1 "example.com/shop/gen/orders/v1" // your generated protobuf package
	"github.com/go-jimu/contrib/message/kafka"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

type paidHandler struct{}

func (paidHandler) Listening() []message.Kind {
	return []message.Kind{message.KindOf(&ordersv1.OrderPaidV1{})}
}

func (paidHandler) Handle(ctx context.Context, msg message.Message) error {
	paid, ok := msg.Payload().(*ordersv1.OrderPaidV1)
	if !ok {
		return fmt.Errorf("unexpected payload %T", msg.Payload())
	}
	_ = paid // delegate once to an application use case
	return nil
}

// run consumes until ctx ends, then shuts the consumer down gracefully.
func run(ctx context.Context) error {
	client, err := kafka.NewClient(
		kgo.SeedBrokers("localhost:9092"),
		kgo.ConsumerGroup("orders-service"),
		kgo.ConsumeTopics("orders.v1.OrderPaidV1"),
		kgo.DisableAutoCommit(),    // required: the consumer commits
		kgo.BlockRebalanceOnPoll(), // required: no rebalance mid-batch
	)
	if err != nil {
		return err
	}
	defer client.Close()

	registry := message.NewPayloadRegistry()
	if err := registry.Register(message.KindOf(&ordersv1.OrderPaidV1{}), func() proto.Message {
		return &ordersv1.OrderPaidV1{}
	}); err != nil {
		return err
	}

	consumer, err := kafka.NewConsumer(
		client,
		kafka.RetryPolicy(kafka.RetryConfig{}),
		kafka.WithPayloadResolver(registry),
		kafka.WithHandlerTimeout(5*time.Second),
		kafka.WithMaxPollRecords(10), // 10 × 5s stays below kgo's 60s RebalanceTimeout
	)
	if err != nil {
		return err
	}

	if err := consumer.Subscribe(paidHandler{}); err != nil {
		return err
	}

	done := make(chan error, 1)
	go func() { done <- consumer.Run(context.Background()) }()

	select {
	case err := <-done:
		return err // the consumer cannot continue
	case <-ctx.Done():
	}
	// Running message handlers finish and are committed; past the deadline they are
	// canceled and their records redelivered later.
	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_ = consumer.Shutdown(shutdownCtx)
	return <-done
}
```

`Run`'s own ctx is not the way to stop it: ending it cancels running message
handlers at once. `Shutdown` stops polling and lets them finish first.

`RetryPolicy` retries a message handler failure in place, after a backoff,
keeping the partition's order, and drops the record after 3 attempts.
`MaxAttempts`, `UnlimitedAttempts`, and `MaxElapsed` size that budget; see
"Consumer failures" in the package documentation before picking one.

Upgrading from v0.5: the default retry backoff gained full jitter. v0.5 waited
1s, 2s, 4s, … up to 1m; v1 waits a random time between 0 and each of those
caps, so 3 attempts now span a few seconds at most. Set `WithRetryBackoff`
with `retry.JitterNone` to keep the v0.5 delays.

## Failed messages

The consumer publishes no retry or dead-letter records. A message handler
marks a failure a retry cannot fix by wrapping `message.ErrPermanent`
(keeping application message handlers free of provider imports). To keep the
records the policy drops, set a `Recoverer`; the offset is committed only
after it succeeds:

```go
consumer, err := kafka.NewConsumer(
	client,
	kafka.RetryPolicy(kafka.RetryConfig{MaxAttempts: 5}),
	kafka.WithPayloadResolver(registry),
	kafka.WithRecoverer(func(ctx context.Context, failure kafka.Error) error {
		return failedMessages.Save(ctx, failure.Record, failure.Err) // your table
	}),
	kafka.WithErrorObserver(func(ctx context.Context, failure kafka.Error) {
		if failure.Final || failure.Stage == kafka.StageRecover {
			alert(ctx, failure)
		}
	}),
)
```

## Share groups

For messages that need no order, `ShareConsumer` consumes a Kafka share group
(Kafka 4.2+). Retries and dead letters are the broker's: a released record is
delivered again, and a rejected one is archived or written to the group's
dead-letter topic when the broker supports it.

```go
client, err := kafka.NewClient(
	kgo.SeedBrokers("localhost:9092"),
	kgo.ShareGroup("notifications-service"),
	kgo.ConsumeTopics("orders.v1.OrderPaidV1"),
	kgo.ShareMaxRecords(16), // about the concurrency below
)

consumer, err := kafka.NewShareConsumer(
	client,
	kafka.ReleaseOrRejectPolicy(),
	kafka.WithPayloadResolver(registry),
	kafka.WithConcurrency(16),
	kafka.WithHandlerTimeout(20*time.Second), // well within the 30s record lock
)
```

Keep the client's share fetches about as large as the concurrency, for example
`kgo.ShareMaxRecords(16)`: a record waiting in the client is already locked.

## Logging

Both consumers log through `WithLogger` (default `slog.Default()`): Info for
start and stop, Warn for failures that heal by themselves (retries, releases,
Recoverer failures, poll errors, slow batches), Error when a message is lost
or `Run` stops, and Debug for batch summaries and partition pauses. Hand the
same logger to the franz-go client with `KgoLogger`:

```go
client, err := kafka.NewClient(
	kgo.SeedBrokers("localhost:9092"),
	// ...
	kgo.WithLogger(kafka.KgoLogger(logger, kgo.LogLevelInfo)),
)
consumer, err := kafka.NewConsumer(client, policy,
	kafka.WithPayloadResolver(registry),
	kafka.WithLogger(logger),
)
```

To log every handled message at Debug, subscribe
`message.Chain(handler, message.Logging(logger))`. The messages and attributes
are listed under "Logging" in the package documentation.

## Publisher Retry

```go
publisher := kafka.NewPublisher(
	client,
	kafka.WithPublishRetry(3, retry.Exponential(retry.ExponentialConfig{
		Min: 100 * time.Millisecond,
		Max: time.Second,
	})),
)
```

## Observability & Tracing

Wire `observe.Propagator` and `observe.Observer` into both publisher and
consumer via `WithPropagator` and `WithObserver` for zero-SDK distributed
tracing and metrics across `outbox`, `kafka`, `message`, and `inbox`.

## Integration Tests

Integration tests use Testcontainers with the `apache/kafka` image and require
Docker:

```sh
cd message/kafka && go test -tags=integration ./...
```
