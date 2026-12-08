package asynq

import (
	"context"
	"fmt"
	"sync"

	"github.com/go-jimu/components/lifecycle"
)

// backend is what Worker and Scheduler need of an asynq server or scheduler:
// ping reaches Redis, start returns once the background loops run, and drain
// blocks until they have stopped.
type backend struct {
	ping  func() error
	start func() error
	drain func()
}

// service runs a backend as a lifecycle.Service. asynq's own Start does not
// block and its Shutdown waits for the drain, so no goroutine of this
// package runs while the backend serves: Start's ping and Shutdown's drain
// each run on one only to honor their ctx. The backend does not stop on its
// own, so service is no lifecycle.Exiter.
type service struct {
	mu      sync.Mutex
	started bool
	stopped bool
	// drained is closed once b.drain returned; nil until the first
	// Shutdown of a started backend.
	drained chan struct{}
}

// startService pings Redis within ctx and then starts b. A failed Start
// leaves s startable again.
func (s *service) startService(ctx context.Context, b backend) error {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.check(); err != nil {
		return err
	}
	// Ping without holding mu, so a concurrent Shutdown is not held up by an
	// unreachable Redis.
	if err := pingWithin(ctx, b.ping); err != nil {
		return err
	}

	s.mu.Lock()
	defer s.mu.Unlock()
	if err := s.checkLocked(); err != nil {
		return err
	}
	if err := b.start(); err != nil {
		return err
	}
	s.started = true
	return nil
}

func (s *service) check() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.checkLocked()
}

func (s *service) checkLocked() error {
	switch {
	case s.stopped:
		return lifecycle.ErrStopped
	case s.started:
		return lifecycle.ErrAlreadyRunning
	default:
		return nil
	}
}

// shutdownService drains b once, and waits for the drain up to ctx. When
// ctx ends first, it returns ctx.Err() while the drain goes on; a later
// Shutdown waits for the same drain.
func (s *service) shutdownService(ctx context.Context, b backend) error {
	if ctx == nil {
		ctx = context.Background()
	}
	s.mu.Lock()
	s.stopped = true
	if !s.started {
		s.mu.Unlock()
		return nil
	}
	if s.drained == nil {
		drained := make(chan struct{})
		s.drained = drained
		go func() {
			defer close(drained)
			b.drain()
		}()
	}
	drained := s.drained
	s.mu.Unlock()

	select {
	case <-drained:
		return nil
	default:
	}
	select {
	case <-drained:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// pingWithin returns ping's error, wrapped with ErrUnreachable, or ctx.Err()
// when ctx ends first. asynq's Ping takes no ctx: a ping abandoned by ctx
// ends on the Redis client's own timeouts.
func pingWithin(ctx context.Context, ping func() error) error {
	done := make(chan error, 1)
	go func() { done <- ping() }()
	select {
	case err := <-done:
		if err != nil {
			return fmt.Errorf("%w: %w", ErrUnreachable, err)
		}
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}
