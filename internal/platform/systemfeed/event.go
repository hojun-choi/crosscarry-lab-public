// Package systemfeed defines the minimal observability event contract used by
// transport cooldown lifecycle hooks in the public core showcase.
package systemfeed

import (
	"context"
	"time"
)

const (
	LevelImportant = "important"
	SourceSystem   = "system"
)

// Event represents a structured operational timeline event.
type Event struct {
	Timestamp     time.Time
	CorrelationID string
	Level         string
	Source        string
	Event         string
	Title         string
	Message       string
	Fields        map[string]any
	Venue         string
}

// Emitter receives operational events emitted by platform subsystems.
type Emitter interface {
	Emit(ctx context.Context, event Event)
}

// EmitTo safely emits event when emitter is non-nil.
func EmitTo(emitter Emitter, ctx context.Context, event Event) {
	if emitter == nil {
		return
	}
	emitter.Emit(ctx, event)
}
