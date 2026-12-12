// Package sharedrequest coalesces overlapping reads of one resource.
package sharedrequest

import (
	"context"
	"errors"
	"sync"
)

// ErrClosed means the owner shut down before a result was published.
var ErrClosed = errors.New("sharedrequest: owner closed")

// Owner shares one in-flight read. Use a separate owner for each distinct
// resource and authorization scope. Results are shared by reference, so
// callers must treat them as immutable.
type Owner[T any] struct {
	read    func(context.Context) (T, error)
	mu      sync.Mutex
	current *flight[T]
	closed  bool
}

type flight[T any] struct {
	cancel  context.CancelFunc
	done    chan struct{}
	waiters int
	value   T
	err     error
}

// New fixes the read operation for this owner. The operation must respect
// cancellation and must not call Read or Close on its own owner.
func New[T any](read func(context.Context) (T, error)) *Owner[T] {
	return &Owner[T]{read: read}
}

// Read shares the result or error with overlapping callers. The caller's
// context only controls its own wait. Completed results are never cached.
func (o *Owner[T]) Read(ctx context.Context) (T, error) {
	var zero T
	for {
		o.mu.Lock()
		if o.closed {
			o.mu.Unlock()
			return zero, ErrClosed
		}
		if err := ctx.Err(); err != nil {
			o.mu.Unlock()
			return zero, err
		}
		f := o.current
		switch {
		case f == nil:
			// An individual caller's deadline must not cancel another caller's read.
			work, cancel := context.WithCancel(context.Background())
			f = &flight[T]{cancel: cancel, done: make(chan struct{}), waiters: 1}
			o.current = f
			go o.run(work, f)
		case f.waiters == 0:
			// The last waiter abandoned this read. Wait for the worker to
			// stop before starting a replacement, even if cancellation is slow.
			o.mu.Unlock()
			select {
			case <-f.done:
				continue
			case <-ctx.Done():
				return zero, ctx.Err()
			}
		default:
			f.waiters++
		}
		o.mu.Unlock()

		select {
		case <-f.done:
			return f.value, f.err
		case <-ctx.Done():
			o.mu.Lock()
			f.waiters--
			last := f.waiters == 0
			o.mu.Unlock()
			if last {
				f.cancel()
			}
			return zero, ctx.Err()
		}
	}
}

func (o *Owner[T]) run(ctx context.Context, f *flight[T]) {
	value, err := o.read(ctx)
	f.cancel()
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.closed {
		f.err = ErrClosed
	} else {
		f.value, f.err = value, err
	}
	o.current = nil
	close(f.done)
}

// Close rejects new reads, cancels the active read and waits for its completion.
// Multiple callers may close the same owner concurrently.
func (o *Owner[T]) Close() {
	o.mu.Lock()
	o.closed = true
	f := o.current
	o.mu.Unlock()
	if f != nil {
		f.cancel()
		<-f.done
	}
}
