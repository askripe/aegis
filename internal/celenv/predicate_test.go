package celenv

import (
	"strings"
	"testing"
	"time"
)

// TestEvalWhenSettingsPredicate covers eval_when (TKM-19, fork D-21): the
// transition evaluates a settings expression over data and a pure time.
func TestEvalWhenSettingsPredicate(t *testing.T) {
	env, err := NewTransition()
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 22, 10, 0, 0, 0, time.UTC)
	cases := []struct {
		name, predicate string
		want            bool
		wantErr         string
	}{
		{name: "literal true", predicate: "true", want: true},
		{name: "literal false", predicate: "false", want: false},
		{name: "record member", predicate: `data.ticket == "SRE-12"`, want: true},
		{name: "time root", predicate: `now > timestamp("2026-11-22T09:00:00Z")`, want: true},
		{name: "time root false", predicate: `now < timestamp("2026-11-22T09:00:00Z")`, want: false},
		{name: "not a bool", predicate: `1`, wantErr: "bool"},
		{name: "unknown root", predicate: `event.at == now`, wantErr: "eval_when"},
		{name: "no nesting", predicate: `eval_when("true", data, now)`, wantErr: "eval_when"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			program, err := env.CompileImports(`eval_when(settings.poll.when, data, event.at)`, false, false)
			if err != nil {
				t.Fatal(err)
			}
			value, err := program.Eval(Vars{
				"settings": mustNative(t, map[string]any{"poll": map[string]any{"when": tc.predicate}}),
				"data":     mustNative(t, map[string]any{"ticket": "SRE-12"}),
				"event":    mustNative(t, map[string]any{"at": at}),
			})
			if tc.wantErr != "" {
				if err == nil || !strings.Contains(err.Error(), tc.wantErr) {
					t.Fatalf("error = %v, want %q", err, tc.wantErr)
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			native, err := value.Native()
			if got, ok := native.(bool); err != nil || !ok || got != tc.want {
				t.Fatalf("value = %#v (%v), want %v", native, err, tc.want)
			}
		})
	}
}

// TestCompilePredicateRejectsOutsideTheSurface keeps the load-time check of a
// settings predicate equal to its run-time compile.
func TestCompilePredicateRejectsOutsideTheSurface(t *testing.T) {
	for _, bad := range []string{`now()`, `data.x.matches("a")`, `event.at == now`, `1 +`, `"text"`} {
		if err := CompilePredicate(bad); err == nil {
			t.Fatalf("predicate %q was accepted", bad)
		}
	}
	for _, good := range []string{`true`, `data.closing != true && now > timestamp("2026-01-01T00:00:00Z")`} {
		if err := CompilePredicate(good); err != nil {
			t.Fatalf("predicate %q rejected: %v", good, err)
		}
	}
}

func mustNative(t *testing.T, v any) Value {
	t.Helper()
	value, err := FromNative(v)
	if err != nil {
		t.Fatal(err)
	}
	return value
}
