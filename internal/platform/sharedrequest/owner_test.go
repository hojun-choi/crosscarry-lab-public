package sharedrequest_test

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/sharedrequest"
)

type result struct {
	value int
	err   error
}

func readAsync(ctx context.Context, owner *sharedrequest.Owner[int]) <-chan result {
	ch := make(chan result, 1)
	go func() {
		value, err := owner.Read(ctx)
		ch <- result{value, err}
	}()
	return ch
}

func TestOverlappingReadsShareErrorThenRetry(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		release := make(chan struct{})
		unavailable := errors.New("unavailable")
		var calls atomic.Int32
		owner := sharedrequest.New(func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-release
				return 0, unavailable
			}
			return 42, nil
		})
		defer owner.Close()
		readers := make([]<-chan result, 3)
		for i := range readers {
			readers[i] = readAsync(t.Context(), owner)
		}
		synctest.Wait()
		close(release)
		for _, reader := range readers {
			if r := <-reader; r.err != unavailable {
				t.Fatalf("expected shared error, got %+v", r)
			}
		}
		if v, err := owner.Read(t.Context()); err != nil || v != 42 || calls.Load() != 2 {
			t.Fatalf("retry value=%d err=%v calls=%d", v, err, calls.Load())
		}
	})
}

func TestFirstDeadlineDoesNotCancelOtherWaiters(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var calls atomic.Int32
		release := make(chan struct{})
		owner := sharedrequest.New(func(ctx context.Context) (int, error) {
			calls.Add(1)
			<-release
			return 42, ctx.Err()
		})
		defer owner.Close()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		first := readAsync(ctx, owner)
		synctest.Wait()
		second := readAsync(t.Context(), owner)
		third := readAsync(t.Context(), owner)
		synctest.Wait()
		if r := <-first; r.err != context.DeadlineExceeded {
			t.Fatalf("first caller got %+v", r)
		}
		close(release)
		for _, reader := range []<-chan result{second, third} {
			if r := <-reader; r.err != nil || r.value != 42 {
				t.Fatalf("remaining caller got %+v", r)
			}
		}
		if calls.Load() != 1 {
			t.Fatalf("got %d physical reads, want 1", calls.Load())
		}
	})
}

func TestAbandonedReadFinishesBeforeReplacement(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		var calls atomic.Int32
		owner := sharedrequest.New(func(ctx context.Context) (int, error) {
			if calls.Add(1) == 1 {
				<-ctx.Done()
				<-cleanup
				return 0, ctx.Err()
			}
			return 7, nil
		})
		defer owner.Close()

		ctx, cancel := context.WithCancel(t.Context())
		first := readAsync(ctx, owner)
		synctest.Wait()
		cancel()
		if r := <-first; r.err != context.Canceled {
			t.Fatalf("abandoning caller got %+v", r)
		}
		next := readAsync(t.Context(), owner)
		impatient, stop := context.WithCancel(t.Context())
		another := readAsync(impatient, owner)
		synctest.Wait()
		stop()
		if r := <-another; r.err != context.Canceled {
			t.Fatalf("caller waiting for cleanup got %+v", r)
		}
		if calls.Load() != 1 {
			t.Fatalf("replacement overlapped cleanup, calls=%d", calls.Load())
		}
		close(cleanup)
		if r := <-next; r.err != nil || r.value != 7 || calls.Load() != 2 {
			t.Fatalf("replacement got %+v, calls=%d", r, calls.Load())
		}
	})
}

func TestCloseWaitsForCleanupAndRejectsNewReads(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		cleanup := make(chan struct{})
		var calls atomic.Int32
		owner := sharedrequest.New(func(ctx context.Context) (int, error) {
			calls.Add(1)
			<-ctx.Done()
			<-cleanup
			return 0, ctx.Err()
		})
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		if _, err := owner.Read(canceled); err != context.Canceled || calls.Load() != 0 {
			t.Fatalf("pre-canceled read err=%v calls=%d", err, calls.Load())
		}
		reader := readAsync(t.Context(), owner)
		synctest.Wait()
		closed := make(chan struct{}, 2)
		for range 2 {
			go func() {
				owner.Close()
				closed <- struct{}{}
			}()
		}
		synctest.Wait()
		if len(closed) != 0 {
			t.Fatal("Close returned before cleanup")
		}
		if _, err := owner.Read(t.Context()); err != sharedrequest.ErrClosed {
			t.Fatalf("new read error=%v", err)
		}
		close(cleanup)
		<-closed
		<-closed
		if r := <-reader; r.err != sharedrequest.ErrClosed {
			t.Fatalf("pending caller got %+v", r)
		}
	})
}

func BenchmarkSharedRequest(b *testing.B) {
	var calls atomic.Int64
	owner := sharedrequest.New(func(context.Context) (int, error) {
		calls.Add(1)
		return 42, nil
	})
	defer owner.Close()
	b.ReportAllocs()
	b.RunParallel(func(pb *testing.PB) {
		for pb.Next() {
			if value, err := owner.Read(b.Context()); value != 42 || err != nil {
				b.Errorf("unexpected read value=%d err=%v", value, err)
				return
			}
		}
	})
	b.ReportMetric(float64(calls.Load())/float64(b.N), "reads/op")
}
