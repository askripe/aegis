package primitive

import (
	"sort"
)

// Test-only accessors (F-959): the binary never reads them; they stay with
// the tests of this package that assert through them.

// RequiredMatchers returns the declared value placeholders in sorted order.
func (t Template) RequiredMatchers() []string {
	out := make([]string, 0, len(t.matchers))
	for name := range t.matchers {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}
