package privatebudget

import (
	"context"
	"errors"
	"sync"
	"testing"
	"testing/synctest"
	"time"
)

func TestCanceledReservationCannotStrandCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		entered, resume := make(chan struct{}), make(chan struct{})
		var once sync.Once
		o, err := NewOwner(Config{
			Aggregate: Pool{Capacity: 1, Window: time.Minute},
			CooldownRemaining: func() (time.Duration, string) {
				once.Do(func() {
					close(entered)
					<-resume
				})
				return 0, ""
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		defer o.Close()
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		result := make(chan error, 1)
		go func() {
			_, err := o.Reserve(ctx, "first", 1)
			result <- err
		}()
		// Pause the actor between its cancellation scan and reservation.
		<-entered
		cancel()
		synctest.Wait()
		close(resume)
		if err := <-result; !errors.Is(err, context.Canceled) {
			t.Fatalf("reserve: %v", err)
		}
		probe, stop := context.WithTimeout(t.Context(), time.Second)
		defer stop()
		release, err := o.Reserve(probe, "next", 1)
		if err != nil {
			t.Fatalf("capacity leaked: %v", err)
		}
		release()
	})
}

func TestCancelWakesReservationWaitingForCapacity(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		o, err := NewOwner(Config{Aggregate: Pool{Capacity: 1, Window: time.Minute}})
		if err != nil {
			t.Fatal(err)
		}
		defer o.Close()
		if err := o.Admit(t.Context(), "/read", 1); err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := o.Reserve(ctx, "blocked", 1); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("reserve: %v", err)
		}
		if d := time.Since(start); d != time.Second {
			t.Fatalf("caller waited %v", d)
		}
	})
}
