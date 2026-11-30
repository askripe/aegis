package primitive

import "testing"

// TestRenderSizePresets covers the E-25 / F-21 answer (amendment P-26): the
// GRL-29 render size accepts only the PRIM-9 presets s, m and l with default
// l; the wide/tall aliases of the temporary answer are removed and refused.
func TestRenderSizePresets(t *testing.T) {
	for size, want := range map[string][2]int{
		"s": {800, 400}, "m": {1000, 500}, "l": {1600, 800},
	} {
		got, ok := renderSize(size)
		if !ok || got != want {
			t.Fatalf("renderSize(%q) = %v, %v; want %v", size, got, ok, want)
		}
	}
	for _, bad := range []string{"", "wide", "tall", "xl", "Wide", "L"} {
		if _, ok := renderSize(bad); ok {
			t.Fatalf("renderSize(%q) was accepted", bad)
		}
	}
}

// TestRenderValidationAcceptsOnlyPresets proves validateRender takes the GRL
// default size l and refuses the removed wide/tall aliases with bad_args.
func TestRenderValidationAcceptsOnlyPresets(t *testing.T) {
	args := RenderArgs{UID: "cbridge-v2-orders", Size: "l", Theme: "light", FromMS: 1000, ToMS: 2000}
	args.PanelID = 17
	_, size, failure := validateRender(args)
	if failure != nil || size != [2]int{1600, 800} {
		t.Fatalf("validateRender(l) = %v, %v", size, failure)
	}
	for _, alias := range []string{"wide", "tall", "huge"} {
		args.Size = alias
		if _, _, failure := validateRender(args); failure == nil || failure.Code != CodeBadArgs {
			t.Fatalf("validateRender(%s) failure = %v, want %s", alias, failure, CodeBadArgs)
		}
	}
}
