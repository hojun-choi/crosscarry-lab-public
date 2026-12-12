package openorders

import (
	"strings"
	"sync"
	"time"
)

// Stream serializes connection changes and incoming batches for one projection.
// Use one Stream for the lifetime of the projection, including reconnects.
type Stream struct {
	mu         sync.Mutex
	projection *Projection
	now        func() time.Time
	generation uint64
	active     bool
}

// NewStream uses the same local clock as the REST reader. A nil clock uses time.Now.
func NewStream(p *Projection, now func() time.Time) *Stream {
	if now == nil {
		now = time.Now
	}
	return &Stream{projection: p, now: now}
}

// BeginStreamGeneration invalidates any in-flight REST read. The caller must
// capture the returned token in the callbacks for this particular connection.
func (s *Stream) BeginStreamGeneration() uint64 {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.generation++
	s.active = true
	s.projection.MarkDegraded("private_transport_connecting")
	return s.generation
}

// EndStreamGeneration ignores delayed disconnects from a replaced socket.
func (s *Stream) EndStreamGeneration(generation uint64, reason string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || generation != s.generation {
		return
	}
	s.active = false
	if strings.TrimSpace(reason) == "" {
		reason = "private_transport_disconnected"
	}
	s.projection.MarkDegraded(reason)
}

// ApplyStreamEvents stamps each event in the batch with one local receipt
// time. Holding the lock through Apply prevents a reconnect between validation
// and insertion into the projection's buffer.
func (s *Stream) ApplyStreamEvents(generation uint64, events []OrderEvent) {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.active || generation != s.generation || len(events) == 0 {
		return
	}
	received := s.now().UnixMilli()
	for _, event := range events {
		event.ReceivedAtMs = received
		s.projection.Apply(event)
	}
}
