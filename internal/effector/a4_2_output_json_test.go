package effector

import "testing"

// TestF1042OutputValidatedInJSONForm proves the processor check behind the
// typed output schemas of D-203 (F-1042): an output is validated in the JSON
// form a caller receives, so a Go []string or []map[string]any member passes a
// schema of type array, and a member of the wrong JSON type is still refused.
func TestF1042OutputValidatedInJSONForm(t *testing.T) {
	schema := map[string]any{
		"type": "object", "additionalProperties": true, "required": []any{"outcome"},
		"properties": map[string]any{
			"outcome":    map[string]any{"type": "string", "enum": []any{"ok"}},
			"duplicates": map[string]any{"type": "array", "items": map[string]any{"type": "string"}},
			"items": map[string]any{"type": "array", "items": map[string]any{"type": "object",
				"properties": map[string]any{"created": map[string]any{"type": "integer"}}}},
		},
	}
	output := map[string]any{"outcome": "ok", "duplicates": []string{"SRE-2"},
		"items": []map[string]any{{"created": int64(1795048636601)}}}
	if err := ValidateValue(schema, output); err == nil {
		t.Fatal("the Go value check accepted []string as an array; the JSON form is what this test is about")
	}
	if err := validateOutputJSON(schema, output); err != nil {
		t.Fatalf("JSON form refused: %v", err)
	}
	if err := validateOutputJSON(schema, map[string]any{"outcome": "ok", "duplicates": "SRE-2"}); err == nil {
		t.Fatal("a string duplicates member was accepted")
	}
	if err := validateOutputJSON(schema, map[string]any{"duplicates": []string{}}); err == nil {
		t.Fatal("an output without outcome was accepted")
	}
}
