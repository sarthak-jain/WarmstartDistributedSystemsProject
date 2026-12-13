// WHAT: Publishes a periodic "heartbeat" event for this component onto a Bus.
// WHY: M0's done-when is "the UI shows a heartbeat event from every component" -- this is
//   the mechanism that satisfies it, and it keeps doing a useful job after M0: a missing
//   heartbeat in the console's topology panel is the simplest possible liveness signal for
//   the whole lifetime of the project.
// CONCEPT: a liveness heartbeat, the same idea as a Raft follower's election timeout reset
//   or a Kubernetes kubelet node-status update -- "I was alive at time T."
package events

import (
	"context"
	"encoding/json"
	"time"
)

// StartHeartbeat publishes a heartbeat Event for component every interval until ctx is
// cancelled. It runs in its own goroutine and returns immediately.
func StartHeartbeat(ctx context.Context, bus *Bus, component string, interval time.Duration) {
	go func() {
		ticker := time.NewTicker(interval)
		defer ticker.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				data, _ := json.Marshal(map[string]any{"interval_ms": interval.Milliseconds()})
				bus.Publish(Event{
					Timestamp: time.Now().UTC(),
					Component: component,
					Kind:      "heartbeat",
					Data:      data,
				})
			}
		}
	}()
}
