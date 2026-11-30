package primitive

import "testing"

// TestPRIM_6_ControlBytesInsertedQuoted checks PRIM-6 literal formatting. It preserves other
// UTF-8 bytes after validating size and escaping the required characters.
func TestPRIM_6_ControlBytesInsertedQuoted(t *testing.T) {
	literal, failure := QuoteMatcher("pod", "a\x01b\x7fc\n\"")
	if failure != nil {
		t.Fatalf("a control byte must be inserted, not refused: %+v", failure)
	}
	if want := "\"a\x01b\x7fc\\n\\\"\""; literal != want {
		t.Fatalf("literal %q, want %q", literal, want)
	}
	registry := NewTemplateRegistry(map[string]string{"vm": "victoria-metrics"})
	if err := registry.Register(Template{ID: "enrich.p.ctl", Kind: "metrics", Datasource: "vm", Text: "up{ {{selector}} }"}); err != nil {
		t.Fatal(err)
	}
	query, failure := registry.Build("enrich.p.ctl", "metrics.query", "vm", map[string]string{"pod": "x\x01y"}, nil)
	if failure != nil || query != "up{ pod=\"x\x01y\" }" {
		t.Fatalf("the query must be built with the byte quoted: %q %+v", query, failure)
	}
	if _, failure := QuoteMatcher("pod", string(make([]byte, 257))); failure == nil {
		t.Fatal("a value over 256 bytes must still be refused")
	}
	if _, failure := QuoteMatcher("pod", "\xff"); failure == nil {
		t.Fatal("invalid UTF-8 must still be refused")
	}
}
