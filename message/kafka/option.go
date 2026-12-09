package kafka

import (
	"context"
	"log/slog"
	"time"

	"github.com/go-jimu/components/message"
	"github.com/go-jimu/components/observe"
	"github.com/go-jimu/components/retry"
	"github.com/twmb/franz-go/pkg/kgo"
	"google.golang.org/protobuf/proto"
)

// TopicResolver returns the topic a message is published to. The default
// returns the Kind string. An error or "" fails Publish.
type TopicResolver func(message.Message) (string, error)

// KindResolver returns the message Kind of a consumed record. The default
// reads the MessageKind header. An error or "" fails the record at
// StageDecode.
type KindResolver func(*kgo.Record) (message.Kind, error)

// PayloadResolver is message.PayloadResolver, usually a
// *message.PayloadRegistry.
type PayloadResolver = message.PayloadResolver

// ErrorObserver sees every consumer failure, retried ones included, for
// Kafka-specific alerts and metrics; the policies alone decide what happens
// to the record. See "Message handlers" and "Shutdown".
type ErrorObserver func(context.Context, Error)

// Recoverer keeps each record the Consumer's FailurePolicy drops; the Error
// carries the source Record. See "Recoverer".
type Recoverer func(context.Context, Error) error

// Option configures NewPublisher, NewConsumer, and NewShareConsumer. Each
// option names what it affects; the others ignore it.
type Option func(*config)

// HeaderNames are the reserved record headers that carry message metadata.
// Configure the publisher and the consumers with the same names.
type HeaderNames struct {
	MessageID   string
	MessageKind string
	OccurredAt  string
}

type config struct {
	codec               Codec
	topicResolver       TopicResolver
	kindResolver        KindResolver
	defaultKindResolver bool
	payloadResolver     PayloadResolver
	errorObserver       ErrorObserver
	observer            observe.Observer
	propagator          observe.Propagator
	logger              *slog.Logger
	recoverer           Recoverer
	retryBackoff        retry.Backoff
	handlerTimeout      time.Duration
	recordContext       func(context.Context, *kgo.Record) context.Context
	commitTimeout       time.Duration
	maxPollRecords      int
	concurrency         int
	maxPollRecordsSet   bool
	deliveryLimit       int
	afterFunc           func(time.Duration, func()) func() bool
	publishRetry        publishRetryConfig
	closeClient         bool
	headerNames         HeaderNames
}

type publishRetryConfig struct {
	maxAttempts int
	backoff     retry.Backoff
}

func defaultConfig() config {
	return config{
		codec:               ProtoCodec{},
		topicResolver:       defaultTopicResolver,
		kindResolver:        defaultKindResolver(defaultHeaderNames()),
		defaultKindResolver: true,
		observer:            observe.NopObserver(),
		propagator:          observe.NopPropagator(),
		retryBackoff: retry.Exponential(retry.ExponentialConfig{
			Min:    time.Second,
			Max:    time.Minute,
			Jitter: retry.JitterFull,
		}),
		commitTimeout:  10 * time.Second,
		maxPollRecords: DefaultMaxPollRecords,
		deliveryLimit:  DefaultDeliveryLimit,
		afterFunc:      func(d time.Duration, f func()) func() bool { return time.AfterFunc(d, f).Stop },
		publishRetry:   publishRetryConfig{maxAttempts: 1},
		headerNames:    defaultHeaderNames(),
	}
}

func defaultHeaderNames() HeaderNames {
	return HeaderNames{
		MessageID:   "jimu-message-id",
		MessageKind: "jimu-message-kind",
		OccurredAt:  "jimu-message-occurred-at",
	}
}

func defaultTopicResolver(msg message.Message) (string, error) {
	if msg.Kind() == "" {
		return "", ErrNoTopic
	}
	return string(msg.Kind()), nil
}

func defaultKindResolver(headers HeaderNames) KindResolver {
	return func(record *kgo.Record) (message.Kind, error) {
		if record == nil {
			return "", ErrNoKind
		}
		for _, header := range record.Headers {
			if header.Key == headers.MessageKind {
				if len(header.Value) == 0 {
					return "", ErrNoKind
				}
				return message.Kind(header.Value), nil
			}
		}
		return "", ErrNoKind
	}
}

// WithCodec replaces the protobuf codec for payloads, for the publisher and
// the consumers. A nil codec is ignored.
func WithCodec(codec Codec) Option {
	return func(cfg *config) {
		if codec != nil {
			cfg.codec = codec
		}
	}
}

// WithTopicResolver sets the publisher's message-to-topic mapping. A nil
// resolver is ignored.
func WithTopicResolver(resolver TopicResolver) Option {
	return func(cfg *config) {
		if resolver != nil {
			cfg.topicResolver = resolver
		}
	}
}

// WithKindResolver sets how the consumers derive a record's Kind, for records
// written by producers other than this package. A nil resolver is ignored.
func WithKindResolver(resolver KindResolver) Option {
	return func(cfg *config) {
		if resolver != nil {
			cfg.kindResolver = resolver
			cfg.defaultKindResolver = false
		}
	}
}

// WithPayloadResolver sets the consumers' payload resolver, which both
// consumer constructors require. A nil resolver is ignored.
func WithPayloadResolver(resolver PayloadResolver) Option {
	return func(cfg *config) {
		if resolver != nil {
			cfg.payloadResolver = resolver
		}
	}
}

// WithPayloadResolverFunc adapts a function into message.PayloadResolver.
func WithPayloadResolverFunc(resolver func(message.Kind) (proto.Message, error)) Option {
	if resolver == nil {
		return WithPayloadResolver(nil)
	}
	return WithPayloadResolver(message.PayloadResolverFunc(resolver))
}

// WithErrorObserver sets the consumers' ErrorObserver. A nil observer is
// ignored.
func WithErrorObserver(observer ErrorObserver) Option {
	return func(cfg *config) {
		if observer != nil {
			cfg.errorObserver = observer
		}
	}
}

// WithObserver sets the observe.Observer notified for publish, consume, and
// recover operations. A nil observer is ignored. See "Tracing and metrics".
func WithObserver(observer observe.Observer) Option {
	return func(cfg *config) {
		if observer != nil {
			cfg.observer = observer
		}
	}
}

// WithPropagator sets the observe.Propagator that carries trace metadata in
// record headers, for the publisher and the consumers. A nil propagator is
// ignored. See "Tracing and metrics".
func WithPropagator(propagator observe.Propagator) Option {
	return func(cfg *config) {
		if propagator != nil {
			cfg.propagator = propagator
		}
	}
}

// WithPublishRetry makes Publish try a failed produce up to maxAttempts times
// in total, waiting backoff.Next(attempt) between attempts or until ctx ends,
// for the publisher. A maxAttempts of 1 or less keeps one attempt; a nil
// backoff uses retry.Exponential defaults (100ms..30s with full jitter). Pass
// retry.Constant(retry.ConstantConfig{}) for no delay.
func WithPublishRetry(maxAttempts int, backoff retry.Backoff) Option {
	return func(cfg *config) {
		cfg.publishRetry.maxAttempts = max(maxAttempts, 1)
		cfg.publishRetry.backoff = backoff
	}
}

// WithCloseClient makes the consumers' Close close the franz-go client.
func WithCloseClient(closeClient bool) Option {
	return func(cfg *config) {
		cfg.closeClient = closeClient
	}
}

// WithHeaderNames replaces the reserved metadata header names, for the
// publisher, the consumers, and the default KindResolver. A zero HeaderNames
// is ignored.
func WithHeaderNames(headers HeaderNames) Option {
	return func(cfg *config) {
		if headers == (HeaderNames{}) {
			return
		}
		cfg.headerNames = headers
		if cfg.defaultKindResolver {
			cfg.kindResolver = defaultKindResolver(headers)
		}
	}
}

// WithRetryBackoff sets the Consumer's retry.Backoff delay before handling a
// record again after FailureActionRetry, and before calling a failed Recoverer
// again. The default is exponential backoff from 1s to 1m with full jitter. A
// nil backoff is ignored.
func WithRetryBackoff(backoff retry.Backoff) Option {
	return func(cfg *config) {
		if backoff != nil {
			cfg.retryBackoff = backoff
		}
	}
}

// WithHandlerTimeout bounds how long the message handlers of one record run,
// for both consumers. At the timeout their ctx is canceled and the record
// fails at StageHandle with an error matching ErrHandlerTimeout. 0 or less,
// the default, sets no timeout. See "Message handlers", and for sizing it,
// "Consumer offsets and rebalances" and "Share groups".
func WithHandlerTimeout(timeout time.Duration) Option {
	return func(cfg *config) {
		cfg.handlerTimeout = timeout
	}
}

// WithRecordContext sets fn to derive each record's ctx after WithPropagator,
// for both consumers. A nil fn, or a nil result, keeps ctx. See "Tracing and
// metrics".
func WithRecordContext(fn func(ctx context.Context, record *kgo.Record) context.Context) Option {
	return func(cfg *config) {
		cfg.recordContext = fn
	}
}

// WithRecoverer sets the Consumer's Recoverer. A nil recoverer is ignored.
func WithRecoverer(recoverer Recoverer) Option {
	return func(cfg *config) {
		if recoverer != nil {
			cfg.recoverer = recoverer
		}
	}
}

// DefaultMaxPollRecords is the default WithMaxPollRecords limit.
const DefaultMaxPollRecords = 500

// WithMaxPollRecords limits the records of one batch, for both consumers. 0 or
// less means no limit. The default is DefaultMaxPollRecords for the Consumer
// and WithConcurrency for the ShareConsumer. See "Consumer offsets and
// rebalances" and "Share groups".
func WithMaxPollRecords(n int) Option {
	return func(cfg *config) {
		cfg.maxPollRecords = max(n, 0)
		cfg.maxPollRecordsSet = true
	}
}

// WithConcurrency sets how many records the ShareConsumer handles at once. 0 or
// less, the default, means runtime.GOMAXPROCS(0). See "Choosing a consumer".
func WithConcurrency(n int) Option {
	return func(cfg *config) {
		cfg.concurrency = n
	}
}

// DefaultDeliveryLimit is Kafka's default share.delivery.count.limit.
const DefaultDeliveryLimit = 5

// WithDeliveryLimit tells the ShareConsumer the share group's
// share.delivery.count.limit, so that a release on the last allowed delivery
// is reported with Error.Final set. The default is DefaultDeliveryLimit; 0 or
// less never marks a release final.
func WithDeliveryLimit(n int) Option {
	return func(cfg *config) {
		cfg.deliveryLimit = max(n, 0)
	}
}

// WithLogger sets the logger of both consumers. The default is slog.Default()
// at construction; a nil logger keeps it. See "Logging".
func WithLogger(logger *slog.Logger) Option {
	return func(cfg *config) {
		if logger != nil {
			cfg.logger = logger
		}
	}
}
