package store

import (
	"time"
)

// Test-only accessors (F-959): the binary never reads them; they stay with
// the tests of this package that assert through them.

// Alive reports whether a revision with Created=written is still within ttl at
// the estimated server time. Decisions involving another instance use this
// instead of decoding a writer-controlled timestamp.
func (c *ServerClock) Alive(written time.Time, ttl time.Duration) bool {
	age := c.Now().Sub(written)
	return !written.IsZero() && ttl > 0 && age >= 0 && age < ttl
}
