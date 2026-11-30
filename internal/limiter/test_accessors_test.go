package limiter

import (
	"fmt"
	"io"
	"strings"
)

// Test-only accessors (F-959): the binary never reads them; they stay with
// the tests of this package that assert through them.

// WritePrometheus writes the limiter metric families in deterministic order.
// It starts no listener and performs no network operation.
func (m *Metrics) WritePrometheus(w io.Writer) error {
	samples := m.Samples()
	for i, sample := range samples {
		if i == 0 || samples[i-1].Name != sample.Name {
			typeName := "counter"
			if sample.Gauge {
				typeName = "gauge"
			}
			if _, err := fmt.Fprintf(w, "# TYPE %s %s\n", sample.Name, typeName); err != nil {
				return err
			}
		}
		labels := ""
		if sample.Key != "" || sample.Reason != "" {
			var parts []string
			if sample.Key != "" {
				parts = append(parts, `key="`+escapeLabel(sample.Key)+`"`)
			}
			if sample.Reason != "" {
				parts = append(parts, `reason="`+escapeLabel(sample.Reason)+`"`)
			}
			labels = "{" + strings.Join(parts, ",") + "}"
		}
		if _, err := fmt.Fprintf(w, "%s%s %g\n", sample.Name, labels, sample.Value); err != nil {
			return err
		}
	}
	return nil
}

func escapeLabel(value string) string {
	value = strings.ReplaceAll(value, `\`, `\\`)
	value = strings.ReplaceAll(value, "\n", `\n`)
	return strings.ReplaceAll(value, `"`, `\"`)
}
