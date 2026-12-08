package kafka

import (
	"context"
	"errors"
	"slices"
	"time"

	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/observe"
	"github.com/go-jimu/components/retry"
	"github.com/twmb/franz-go/pkg/kerr"
	"github.com/twmb/franz-go/pkg/kgo"
)

type producerClient interface {
	ProduceSync(context.Context, ...*kgo.Record) kgo.ProduceResults
}

type publisher struct {
	client producerClient
	cfg    config
}

// NewPublisher returns a message.Publisher that produces to Kafka through
// client, which may be the consumer's client. Runtime composition owns and
// closes the client; the publisher has no Close. It honors WithCodec,
// WithTopicResolver, WithHeaderNames, WithPublishRetry, WithPropagator, and
// WithObserver.
//
// Publish maps the message to a record and produces it synchronously,
// returning after the broker acknowledges it under the client's acks setting.
// It returns ErrNilClient for a nil client, ErrNilPayload or ErrNoTopic (or the
// resolver's error) before producing, and otherwise the last franz-go produce
// error. Publish is safe for concurrent use.
func NewPublisher(client *kgo.Client, opts ...Option) message.Publisher {
	cfg := defaultConfig()
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	var producer producerClient
	if client != nil {
		producer = client
	}
	return newPublisher(producer, cfg)
}

func newPublisher(client producerClient, cfg config) message.Publisher {
	return &publisher{
		client: client,
		cfg:    cfg,
	}
}

func (p *publisher) Publish(ctx context.Context, msg message.Message) (err error) {
	if p.client == nil {
		return ErrNilClient
	}

	startedAt := time.Now()
	record, recErr := messageToRecord(msg, p.cfg)
	topic := ""
	if record != nil {
		topic = record.Topic
	}
	obsCtx, end := observe.Start(ctx, p.cfg.observer, observe.Operation{
		Component: observe.ComponentMessage,
		Action:    actionPublish,
		Role:      observe.RoleProducer,
		Kind:      string(msg.Kind()),
		Key:       msg.Key(),
		ID:        msg.ID(),
		Queue:     topic,
	})
	panicked := true
	defer func() {
		if panicked {
			end(observe.Result{Outcome: observe.OutcomePanic, Duration: time.Since(startedAt), Final: true})
			return
		}
		if err != nil {
			end(observe.Result{Outcome: observe.OutcomeError, Err: err, Duration: time.Since(startedAt), Final: true})
			return
		}
		end(observe.Result{Outcome: observe.OutcomeSuccess, Duration: time.Since(startedAt)})
	}()

	if recErr != nil {
		panicked = false
		return recErr
	}
	injectRecordHeaders(obsCtx, p.cfg, msg, record)

	attempts := p.cfg.publishRetry.maxAttempts
	if attempts <= 1 {
		err = p.client.ProduceSync(obsCtx, record).FirstErr()
	} else {
		err = retry.Do(obsCtx, func(ctx context.Context) error {
			return p.client.ProduceSync(ctx, cloneProduceRecord(record)).FirstErr()
		},
			retry.WithMaxAttempts(attempts),
			retry.WithBackoff(p.cfg.publishRetry.backoff),
			retry.WithIf(isRetriableProduceError),
		)
	}
	panicked = false
	return err
}

func cloneProduceRecord(src *kgo.Record) *kgo.Record {
	return &kgo.Record{
		Topic:     src.Topic,
		Key:       src.Key,
		Value:     src.Value,
		Timestamp: src.Timestamp,
		Headers:   slices.Clone(src.Headers),
	}
}

func isRetriableProduceError(err error) bool {
	if err == nil || errors.Is(err, kgo.ErrClientClosed) {
		return false
	}
	if ke, ok := errors.AsType[*kerr.Error](err); ok {
		return ke.Retriable
	}
	return true
}

func injectRecordHeaders(ctx context.Context, cfg config, msg message.Message, record *kgo.Record) {
	if cfg.propagator == nil || cfg.propagator == observe.NopPropagator() {
		return
	}
	carrier := observe.Carrier{}
	observe.Inject(ctx, cfg.propagator, carrier)
	if len(carrier) == 0 {
		return
	}
	reserved := reservedHeaders(cfg)
	existing := msg.Headers()
	for k, v := range carrier {
		if _, isReserved := reserved[k]; isReserved {
			continue
		}
		if _, hasHeader := existing[k]; hasHeader {
			continue
		}
		record.Headers = appendHeader(record.Headers, k, v)
	}
}

// NewClient calls kgo.NewClient. The options a consuming client needs are in
// Runtime composition in the package documentation.
func NewClient(opts ...kgo.Opt) (*kgo.Client, error) {
	return kgo.NewClient(opts...)
}
