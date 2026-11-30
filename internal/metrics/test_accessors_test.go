package metrics

// Test-only accessors (F-959): the binary never reads them; they stay with
// the tests of this package that assert through them.

// SeriesCount returns the exported aegis time-series count, including every
// histogram bucket, sum and count and the refusal counter, but excluding
// Go/process collectors.
func (r *Registry) SeriesCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.used + 1
}
