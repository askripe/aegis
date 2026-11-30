package outbox

import "github.com/askripe/aegis/internal/scheduler"

// Lease returns the sweep lease for deterministic tests. Production drives the
// lease through Sweeper.Acquire, Sweeper.SweepOnce, and Sweeper.Run.
func (s *Sweeper) Lease() *scheduler.Lease { return s.lease }
