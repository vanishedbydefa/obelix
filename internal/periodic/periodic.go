// Package periodic provides the ticking loop shared by every background
// sweep runner (internal/gc, internal/verify): run fn, then again on every
// tick of interval, until ctx is cancelled.
package periodic

import (
	"context"
	"time"
)

// Run calls fn, then again on every tick of interval, until ctx is
// cancelled. It always calls fn at least once before waiting on the first
// tick.
func Run(ctx context.Context, interval time.Duration, fn func(ctx context.Context)) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		fn(ctx)
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
		}
	}
}
