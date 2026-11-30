package primitive

import (
	"strings"
	"testing"

	"gopkg.in/yaml.v3"
)

// multilineTemplateYAML is a query template written as a YAML block scalar,
// the form the owner chose for long queries of the variables-module example
// (container memory usage of limit by container).
const multilineTemplateYAML = `template: |-
  sum by (container) (
    container_memory_working_set_bytes{ {{selector}},pod!="",container!="",container!="POD",image!="",metrics_path="/metrics/cadvisor" }
  )
  /
  (
    sum by (container) (kube_pod_container_resource_limits{ {{selector}},container!="",resource="memory" }) > 0
  )
`

// TestPRIM_24_MultilineTemplate covers a multi-line query template (PRIM-24):
// registration accepts it, the substitution replaces every {{selector}} and
// keeps every line break and literal unchanged, and the result is the same
// query as the one-line form apart from whitespace.
func TestPRIM_24_MultilineTemplate(t *testing.T) {
	var doc struct {
		Template string `yaml:"template"`
	}
	if err := yaml.Unmarshal([]byte(multilineTemplateYAML), &doc); err != nil {
		t.Fatal(err)
	}
	if strings.Count(doc.Template, "\n") != 6 {
		t.Fatalf("block scalar did not keep the lines: %q", doc.Template)
	}
	registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
	if err := registry.Register(Template{ID: "enrich.cbridge-prod.container-memory", Kind: "metrics", Datasource: "vm", Text: doc.Template}); err != nil {
		t.Fatalf("multi-line template must register: %v", err)
	}
	query, failure := registry.Build("enrich.cbridge-prod.container-memory", "metrics.query_range", "vm", map[string]string{"namespace": "prod"}, nil)
	if failure != nil {
		t.Fatalf("multi-line template must build: %+v", failure)
	}
	want := strings.ReplaceAll(doc.Template, "{{selector}}", `namespace="prod"`)
	if query != want {
		t.Fatalf("built query\n%s\nwant\n%s", query, want)
	}
	if strings.Contains(query, "{{") || strings.Count(query, "\n") != 6 {
		t.Fatalf("substitution changed the lines or left a placeholder: %q", query)
	}
	oneLine := strings.Join(strings.Fields(want), " ")
	if !strings.Contains(oneLine, `container_memory_working_set_bytes{ namespace="prod",pod!=""`) ||
		!strings.Contains(oneLine, `kube_pod_container_resource_limits{ namespace="prod",container!="",resource="memory" }) > 0`) {
		t.Fatalf("built query differs from the one-line form: %s", oneLine)
	}
}
