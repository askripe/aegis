package primitive

import "testing"

// TestPRIM_6_ControlBytesInsertedQuoted covers F-533 (owner answer E-43): a
// label value with a control byte other than the five escaped ones is
// inserted inside the double-quoted literal, not refused; the length and
// UTF-8 checks stay.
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
