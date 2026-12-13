// WHAT: An http.Handler that subscribes a connecting client to a Bus and streams every
//   subsequent event to it as Server-Sent Events.
// WHY: this is "GET /events" for every component (docs/SPEC.md section 5.4/5.5), introduced
//   in M0.
// CONCEPT: SSE over WebSockets, see docs/DESIGN.md decision D1 for why: every stream here is
//   server -> client only, so EventSource's built-in reconnect and plain-HTTP framing are a
//   better fit than a bidirectional protocol nothing in this system needs.
package events

import (
	"encoding/json"
	"fmt"
	"net/http"
)

// SSEHandler returns an http.HandlerFunc that serves bus as a Server-Sent Events stream.
// Each connection gets its own subscription and its own goroutine for the lifetime of the
// request; the handler returns (closing the connection) when the client disconnects or the
// request context is cancelled, whichever happens first.
func SSEHandler(bus *Bus) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		flusher, ok := w.(http.Flusher)
		if !ok {
			http.Error(w, "streaming unsupported", http.StatusInternalServerError)
			return
		}

		w.Header().Set("Content-Type", "text/event-stream")
		w.Header().Set("Cache-Control", "no-cache")
		w.Header().Set("Connection", "keep-alive")
		// CORS: the console and a component can run on different ports in dev/compose.
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.WriteHeader(http.StatusOK)
		flusher.Flush()

		ch, unsubscribe := bus.Subscribe()
		defer unsubscribe()

		ctx := r.Context()
		for {
			select {
			case <-ctx.Done():
				// FAILURE: the browser tab closed or navigated away; nothing to clean up
				// beyond the deferred unsubscribe.
				return
			case ev, open := <-ch:
				if !open {
					return
				}
				payload, err := json.Marshal(ev)
				if err != nil {
					continue // LEARN: a single bad event is skipped, not fatal to the stream.
				}
				fmt.Fprintf(w, "data: %s\n\n", payload)
				flusher.Flush()
			}
		}
	}
}
