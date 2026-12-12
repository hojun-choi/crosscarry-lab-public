package cooldown

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/hojun-choi/crosscarry-lab-public/internal/platform/systemfeed"
)

type captureEvent func(systemfeed.Event)

func (f captureEvent) Emit(_ context.Context, event systemfeed.Event) { f(event) }

func TestLifecycleRejectsStaleSuccessAfterDuplicateSignal(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	var events []systemfeed.Event
	o := NewLifecycleOwner(func() time.Time { return now }, captureEvent(func(e systemfeed.Event) {
		events = append(events, e)
	}))
	signal := LifecycleSignal{Venue: "demo", Status: 429, RetryAt: now.Add(time.Minute), Reason: "quota"}
	before := o.BeginRESTAttempt("demo", "read", now)
	if !o.Observe(signal) {
		t.Fatal("missing enter event")
	}
	early := o.BeginRESTAttempt("demo", "read", signal.RetryAt.Add(-time.Millisecond))
	now = signal.RetryAt
	for _, attempt := range []RESTAttempt{before, early} {
		if o.RecoverREST(attempt, now) {
			t.Fatal("accepted a request started before the deadline")
		}
	}
	previous := o.BeginRESTAttempt("demo", "read", now)
	if o.Observe(signal) {
		t.Fatal("duplicate generated an event")
	}
	if o.RecoverREST(previous, now) {
		t.Fatal("accepted a request started before a new failure")
	}
	fresh := o.BeginRESTAttempt("demo", "read", now)
	if !o.RecoverREST(fresh, now) || o.RecoverREST(fresh, now) {
		t.Fatal("expected exactly one recovery")
	}
	if len(events) != 2 || events[0].Event != "venue_cooldown_enter" || events[1].Event != "venue_cooldown_recover" ||
		events[0].CorrelationID == "" || events[0].CorrelationID != events[1].CorrelationID {
		t.Fatalf("events: %+v", events)
	}
	o.Observe(signal)
	if o.RecoverREST(fresh, now) {
		t.Fatal("old token recovered a new generation")
	}
}

func TestLifecycleKeepsBanAndLongestDeadline(t *testing.T) {
	now := time.Unix(100, 0).UTC()
	var last systemfeed.Event
	o := NewLifecycleOwner(func() time.Time { return now }, captureEvent(func(e systemfeed.Event) { last = e }))
	end := now.Add(time.Hour)
	o.Observe(LifecycleSignal{Venue: "demo", Status: 418, Severity: SeverityBanned, RetryAt: end, Reason: "ban"})
	o.Observe(LifecycleSignal{Venue: "demo", Status: 429, RetryAt: now.Add(time.Minute), Reason: "quota"})
	if last.Fields["severity"] != "banned" || last.Fields["status"] != 418 {
		t.Fatalf("ban downgraded: %+v", last)
	}
	if o.RecoverREST(o.BeginRESTAttempt("demo", "read", end.Add(-time.Second)), end) {
		t.Fatal("ban shortened")
	}
	if !o.RecoverREST(o.BeginRESTAttempt("demo", "read", end), end) {
		t.Fatal("deadline did not expire")
	}
}

func TestLifecycleConcurrentRecoveryRespectsPublicationOrder(t *testing.T) {
	for _, blockOn := range []string{"venue_cooldown_enter", "venue_cooldown_escalate"} {
		t.Run(blockOn, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ready, resume := make(chan struct{}), make(chan struct{})
				events := make(chan string, 3)
				o := NewLifecycleOwner(time.Now, captureEvent(func(e systemfeed.Event) {
					if e.Event == blockOn {
						close(ready)
						<-resume
					}
					events <- e.Event
				}))
				s := LifecycleSignal{Venue: "demo", Status: 429, RetryAt: time.Now()}
				if blockOn == "venue_cooldown_escalate" {
					o.Observe(s)
					if <-events != "venue_cooldown_enter" {
						t.Fatal("missing enter event")
					}
					s.Status = 418
					s.Severity = SeverityBanned
				}
				done := make(chan bool, 2)
				go func() { done <- o.Observe(s) }()
				<-ready
				attempt := o.BeginRESTAttempt("demo", "read", time.Now())
				go func() { done <- o.RecoverREST(attempt, time.Now()) }()
				synctest.Wait()
				if len(events) != 0 || len(done) != 0 {
					t.Error("recovery bypassed the blocked publisher")
				}
				close(resume)
				if !<-done || !<-done {
					t.Fatal("transition unexpectedly suppressed")
				}
				if len(events) != 2 || <-events != blockOn || <-events != "venue_cooldown_recover" {
					t.Fatal("incorrect transition order")
				}
			})
		})
	}
}
