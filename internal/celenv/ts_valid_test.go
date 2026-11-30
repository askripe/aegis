package celenv

import "testing"

// TestF1007TSValidMatchesTimestamp checks the PRC-24 helper ts_valid of the
// owner answer E-53 to F-1007 (P-88): it is true exactly when timestamp() of
// the process environment accepts the string, so a validation term built on
// it guarantees that a later timestamp() of the same value does not fail.
func TestF1007TSValidMatchesTimestamp(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want bool
	}{
		{"2026-11-22T10:00:00Z", true},
		{"2026-11-22T10:00:00.123456789Z", true},
		{"2026-11-22T12:00:00+02:00", true},
		{"0001-01-01T00:00:00Z", true},
		{"9999-12-31T23:59:59Z", true},
		{"", false},
		{"yesterday", false},
		{"2026-11-22", false},
		{"1764000000", false},
		{"2026-11-22 10:00:00Z", false},
		{"2026-11-22T10:00:00", false},
		{"2026-13-01T00:00:00Z", false},
		{"9999-12-31T23:59:59-01:00", false},
	} {
		t.Run(tc.in, func(t *testing.T) {
			if got := TSValid(tc.in); got != tc.want {
				t.Fatalf("TSValid(%q) = %v, want %v", tc.in, got, tc.want)
			}
			value, err := FromNative(tc.in)
			if err != nil {
				t.Fatal(err)
			}
			out, err := compileTransition(t, `ts_valid(event)`).Eval(Vars{"event": value})
			if err != nil {
				t.Fatal(err)
			}
			if got, ok := out.AsBool(); !ok || got != tc.want {
				t.Fatalf("CEL ts_valid(%q) = %v, %v; want %v", tc.in, got, ok, tc.want)
			}
			_, convErr := compileTransition(t, `timestamp(event)`).Eval(Vars{"event": value})
			if (convErr == nil) != tc.want {
				t.Fatalf("timestamp(%q) error = %v, but ts_valid = %v", tc.in, convErr, tc.want)
			}
		})
	}
	if _, err := compileTransition(t, `ts_valid(event)`).Eval(Vars{"event": Int(1)}); err == nil {
		t.Fatal("ts_valid of an int did not fail")
	}
}
