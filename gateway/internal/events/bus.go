// WHAT: An in-process event bus. Any goroutine can Publish an Event; any number of
//   subscribers (one per connected SSE client) receive every event published after they
//   subscribed, in order.
// WHY: introduced in M0 so every component can expose "GET /events" uniformly. The gateway
//   also uses this bus as the merge point for events fanned in from worker agents (see
//   fanin.go), so the console's single SSE connection carries the whole system's activity.
// CONCEPT: a single-writer-per-subscriber pub/sub hub, the same shape used by Kubernetes'
//   watch API and most "live event feed" UIs (e.g. GitHub Actions' live log streaming).
package events

import (
	"encoding/json"
	"sync"
	"time"
)

// Event is the wire shape described in docs/SPEC.md section 5.5. DataJSON is kept as a raw
// JSON object (already-encoded) rather than map[string]any so callers can pass strongly
// typed payloads through json.Marshal once and this package never has to know their shape.
type Event struct {
	Timestamp time.Time       `json:"ts"`
	Component string          `json:"component"`
	Kind      string          `json:"kind"`
	TraceID   string          `json:"trace_id,omitempty"`
	Shard     *uint32         `json:"shard,omitempty"`
	Data      json.RawMessage `json:"data,omitempty"`
}

// Bus fans a stream of Events out to any number of subscribers.
//
// INVARIANT: Publish never blocks on a slow subscriber. A subscriber whose channel is full
// is dropped (its connection will see a gap, not a stall) rather than letting one slow
// browser tab apply backpressure to the whole system -- the event stream is a best-effort
// observability feed, not a durable log.
type Bus struct {
	mu   sync.Mutex
	subs map[chan Event]struct{}
}

func NewBus() *Bus {
	return &Bus{subs: make(map[chan Event]struct{})}
}

// Subscribe registers a new listener and returns a channel of events plus an unsubscribe
// function. The caller must call unsubscribe when done (typically via defer) or the
// channel leaks for the lifetime of the Bus.
func (b *Bus) Subscribe() (<-chan Event, func()) {
	ch := make(chan Event, 64) // FAILURE: a burst larger than this drops events for this subscriber, see INVARIANT above.
	b.mu.Lock()
	b.subs[ch] = struct{}{}
	b.mu.Unlock()

	unsubscribe := func() {
		b.mu.Lock()
		delete(b.subs, ch)
		b.mu.Unlock()
		close(ch)
	}
	return ch, unsubscribe
}

// Publish delivers ev to every current subscriber. Safe to call from any goroutine.
func (b *Bus) Publish(ev Event) {
	b.mu.Lock()
	defer b.mu.Unlock()
	for ch := range b.subs {
		select {
		case ch <- ev:
		default:
			// PERF: dropping here instead of blocking keeps Publish O(subscribers) and
			// non-blocking regardless of how slow any single consumer is.
		}
	}
}
