package kafka

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/go-jimu/components/lifecycle"
)

// readinessCase builds one consumer with a fake client whose Ping is ping.
type readinessCase struct {
	name string
	// build returns the consumer, its Run ctx, and how many polls it made.
	build func(t *testing.T, ping func(context.Context) error) (consumer, context.Context, func() int)
}

type consumer interface {
	lifecycle.Runner
	lifecycle.Readier
}

var readinessCases = []readinessCase{
	{"Consumer", func(t *testing.T, ping func(context.Context) error) (consumer, context.Context, func() int) {
		h := newHarness(t, DropAndCommitPolicy())
		h.client.ping = ping
		return h.consumer, h.ctx, func() int {
			h.client.mu.Lock()
			defer h.client.mu.Unlock()
			return h.client.pollCount
		}
	}},
	{"ShareConsumer", func(t *testing.T, ping func(context.Context) error) (consumer, context.Context, func() int) {
		h := newShareHarness(t, ReleaseOrRejectPolicy())
		h.client.ping = ping
		return h.consumer, h.ctx, func() int {
			h.client.mu.Lock()
			defer h.client.mu.Unlock()
			return h.client.pollCount
		}
	}},
}

func isClosed(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	default:
		return false
	}
}

// Intent: Ready closes only once a broker answered, before Run polls, so an
// adapted Start returns once the consumer can serve.
func TestConsumerReadyAfterPing(t *testing.T) {
	for _, tc := range readinessCases {
		t.Run(tc.name, func(t *testing.T) {
			pinging, answer := make(chan struct{}), make(chan struct{})
			c, ctx, polls := tc.build(t, func(context.Context) error {
				close(pinging)
				<-answer
				return nil
			})

			runDone := startRun(func() error { return c.Run(ctx) })
			receive(t, pinging, "ping")
			if isClosed(c.Ready()) || polls() != 0 {
				t.Fatalf("ready = %v, polls = %d before the broker answered; want neither", isClosed(c.Ready()), polls())
			}
			close(answer)
			receive(t, c.Ready(), "Ready")
			if err := receive(t, runDone, "Run return"); err != nil {
				t.Fatalf("Run error = %v, want nil", err)
			}
			if polls() == 0 {
				t.Fatal("Run never polled after it was ready")
			}
		})
	}
}

// Intent: when no broker answers, Run fails before it serves, so the
// adapted Start fails with ErrUnreachable and the cause, and nothing polls.
func TestConsumerUnreachableFailsAdaptedStart(t *testing.T) {
	for _, tc := range readinessCases {
		t.Run(tc.name, func(t *testing.T) {
			cause := errors.New("dial tcp: connection refused")
			c, _, polls := tc.build(t, func(context.Context) error { return cause })

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			err := lifecycle.Adapt("kafka", c).Start(ctx)
			if !errors.Is(err, ErrUnreachable) || !errors.Is(err, cause) {
				t.Fatalf("Start error = %v, want ErrUnreachable wrapping the cause", err)
			}
			if isClosed(c.Ready()) || polls() != 0 {
				t.Fatalf("ready = %v, polls = %d; want neither", isClosed(c.Ready()), polls())
			}
		})
	}
}

// Intent: a Shutdown while Run waits for a broker ends the ping, and Run
// returns nil without polling: it drained without having served.
func TestConsumerShutdownDuringPing(t *testing.T) {
	for _, tc := range readinessCases {
		t.Run(tc.name, func(t *testing.T) {
			pinging := make(chan struct{})
			c, ctx, polls := tc.build(t, func(ctx context.Context) error {
				close(pinging)
				<-ctx.Done()
				return ctx.Err()
			})

			runDone := startRun(func() error { return c.Run(ctx) })
			receive(t, pinging, "ping")
			shutdownCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := c.Shutdown(shutdownCtx); err != nil {
				t.Fatalf("Shutdown error = %v, want nil", err)
			}
			if err := receive(t, runDone, "Run return"); err != nil {
				t.Fatalf("Run error = %v, want nil", err)
			}
			if isClosed(c.Ready()) || polls() != 0 {
				t.Fatalf("ready = %v, polls = %d; want neither", isClosed(c.Ready()), polls())
			}
		})
	}
}
