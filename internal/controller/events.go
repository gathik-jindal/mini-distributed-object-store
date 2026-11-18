package controller

import (
	"context"
	"log/slog"
	"sync"
	"time"
)

// Event is one structured controller event (WORKER_DEAD, REPAIR_DONE, ...),
// kept in memory so the dashboard can show a live feed.
type Event struct {
	Seq   int64          `json:"seq"`
	Time  string         `json:"time"`
	Level string         `json:"level"`
	Msg   string         `json:"msg"`
	Attrs map[string]any `json:"attrs"`
}

// EventLog is a bounded ring of recent events.
type EventLog struct {
	mu   sync.Mutex
	buf  []Event
	next int64
	max  int
}

func NewEventLog(max int) *EventLog { return &EventLog{max: max} }

// Events holds the controller's recent events (filled by EventHandler).
var Events = NewEventLog(1000)

func (l *EventLog) add(e Event) {
	l.mu.Lock()
	defer l.mu.Unlock()
	l.next++
	e.Seq = l.next
	l.buf = append(l.buf, e)
	if len(l.buf) > l.max {
		l.buf = append([]Event(nil), l.buf[len(l.buf)-l.max:]...)
	}
}

// Since returns events with Seq > after (at most the newest limit) and the latest Seq.
func (l *EventLog) Since(after int64, limit int) ([]Event, int64) {
	l.mu.Lock()
	defer l.mu.Unlock()
	out := []Event{}
	for _, e := range l.buf {
		if e.Seq > after {
			out = append(out, e)
		}
	}
	if len(out) > limit {
		out = out[len(out)-limit:]
	}
	return out, l.next
}

func isEventName(s string) bool {
	if s == "" {
		return false
	}
	for _, r := range s {
		if !(r >= 'A' && r <= 'Z' || r == '_' || r >= '0' && r <= '9') {
			return false
		}
	}
	return true
}

// EventHandler wraps a slog.Handler and copies every event-style record
// (message in UPPER_SNAKE_CASE) into Events before passing it on.
func EventHandler(next slog.Handler) slog.Handler { return &eventHandler{next: next, log: Events} }

type eventHandler struct {
	next  slog.Handler
	log   *EventLog
	attrs []slog.Attr
}

func (h *eventHandler) Enabled(ctx context.Context, l slog.Level) bool { return h.next.Enabled(ctx, l) }

func (h *eventHandler) Handle(ctx context.Context, r slog.Record) error {
	if isEventName(r.Message) {
		attrs := map[string]any{}
		add := func(a slog.Attr) bool {
			if a.Key == "component" {
				return true
			}
			switch v := a.Value.Any().(type) {
			case error:
				attrs[a.Key] = v.Error()
			case time.Duration:
				attrs[a.Key] = v.String()
			default:
				attrs[a.Key] = v
			}
			return true
		}
		for _, a := range h.attrs {
			add(a)
		}
		r.Attrs(add)
		h.log.add(Event{Time: r.Time.UTC().Format("2006-01-02T15:04:05.000Z"), Level: r.Level.String(), Msg: r.Message, Attrs: attrs})
	}
	return h.next.Handle(ctx, r)
}

func (h *eventHandler) WithAttrs(as []slog.Attr) slog.Handler {
	return &eventHandler{next: h.next.WithAttrs(as), log: h.log, attrs: append(append([]slog.Attr(nil), h.attrs...), as...)}
}

func (h *eventHandler) WithGroup(name string) slog.Handler {
	return &eventHandler{next: h.next.WithGroup(name), log: h.log, attrs: h.attrs}
}
