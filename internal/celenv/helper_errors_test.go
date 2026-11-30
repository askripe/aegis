package celenv

import (
	"strings"
	"testing"
)

// TestHelperErrorsNameTheCallingHelper covers F-914 (3): a rejected argument
// of a shared text or composition helper is reported under the name of the
// helper the transition called.
func TestHelperErrorsNameTheCallingHelper(t *testing.T) {
	if _, err := MDPrepared("xxx", 0); err == nil || !strings.HasPrefix(err.Error(), "md_prepared:") {
		t.Fatalf("MDPrepared error = %v, want the md_prepared: prefix", err)
	}
	if _, err := MDText("xxx", -1); err == nil || !strings.HasPrefix(err.Error(), "md_text:") {
		t.Fatalf("MDText error = %v, want the md_text: prefix", err)
	}
	header, err := FromNative(map[string]any{"bogus": 1})
	if err != nil {
		t.Fatal(err)
	}
	item, err := FromNative(map[string]any{"text": "a"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := AggComposePrepared([]Value{item}, header); err == nil || !strings.HasPrefix(err.Error(), "agg_compose_prepared:") {
		t.Fatalf("AggComposePrepared error = %v, want the agg_compose_prepared: prefix", err)
	}
	if _, err := AggComposeComment([]Value{item}, header); err == nil || !strings.HasPrefix(err.Error(), "agg_compose_comment:") {
		t.Fatalf("AggComposeComment error = %v, want the agg_compose_comment: prefix", err)
	}
}
