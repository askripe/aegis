package store

import (
	"sync"
	"time"
)

// ServerClock estimates current server time from the latest observed revision
// timestamp plus local monotonic elapsed time. It never trusts a writer's value.
type ServerClock struct {
	mu       sync.RWMutex
	latest   time.Time
	observed time.Time
	now      func() time.Time
}

// NewServerClock returns an empty estimator. Until Observe is called, Now uses
// the local wall clock; stores call Observe for every Get, list, and watch entry.
func NewServerClock() *ServerClock {
	return &ServerClock{now: time.Now}
}

// Observe records a server revision timestamp. Older observations never move
// the estimate backwards.
func (c *ServerClock) Observe(serverTime time.Time) {
	if c == nil || serverTime.IsZero() {
		return
	}
	now := c.now()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.latest.IsZero() || serverTime.After(c.latest) {
		c.latest = serverTime
		c.observed = now
	}
}

// Now returns the latest server timestamp plus monotonic time since observation.
func (c *ServerClock) Now() time.Time {
	if c == nil {
		return time.Now()
	}
	c.mu.RLock()
	latest, observed := c.latest, c.observed
	c.mu.RUnlock()
	if latest.IsZero() {
		return c.now()
	}
	return latest.Add(c.now().Sub(observed))
}
