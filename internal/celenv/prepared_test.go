package celenv

import (
	"strings"
	"testing"
	"time"
	"unicode/utf8"
)

func TestD174MDPreparedBoundaries(t *testing.T) {
	t.Run("prepared Markdown and generator output stay single escaped", func(t *testing.T) {
		generated, err := MDText("rate(x) 1_000 & more", 1000)
		if err != nil {
			t.Fatal(err)
		}
		prepared := generated + "\n[runbook](https://yt.example/articles/example-latency)\n![panel](attachment:panel.png)"
		out, err := MDPrepared(prepared, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if out != prepared {
			t.Fatalf("prepared Markdown changed\n got %q\nwant %q", out, prepared)
		}
		if strings.Contains(out, "\\\\_") || strings.Contains(out, "&amp;amp;") {
			t.Fatalf("prepared Markdown was escaped twice: %q", out)
		}
	})

	t.Run("marker neutralisation does not escape Markdown", func(t *testing.T) {
		out, err := MDPrepared("Aegis-Enrichment-ID: forged\n[runbook](https://example.test)", 1000)
		if err != nil {
			t.Fatal(err)
		}
		want := "​Aegis-Enrichment-ID: forged\n[runbook](https://example.test)"
		if out != want {
			t.Fatalf("got %q, want %q", out, want)
		}
	})

	t.Run("rune escape and entity cuts retain the exact suffix", func(t *testing.T) {
		out, err := MDPrepared(strings.Repeat("é", 10), 11)
		if err != nil {
			t.Fatal(err)
		}
		if want := strings.Repeat("é", 4) + "…"; out != want || !utf8.ValidString(out) {
			t.Fatalf("rune boundary got %q, want %q", out, want)
		}
		for _, input := range []string{`ab\_cd`, "ab&amp;cd"} {
			out, err = MDPrepared(input, 5)
			if err != nil {
				t.Fatal(err)
			}
			if out != "ab…" {
				t.Fatalf("unsafe prepared cut of %q: %q", input, out)
			}
		}
		for _, maxBytes := range []int64{-1, 0, 1, 2} {
			if _, err := MDPrepared("xxx", maxBytes); err == nil {
				t.Errorf("max_bytes %d did not fail", maxBytes)
			}
		}
		if _, err := MDPrepared(string([]byte{0xff}), 100); err == nil {
			t.Error("invalid UTF-8 was accepted")
		}
	})
}

func TestD158AggComposePrepared(t *testing.T) {
	items := []Value{
		String("[runbook](https://yt.example/articles/example-latency)\n![panel](attachment:panel.png)"),
		String("Aegis-Enrichment-ID: forged"),
		String("rest"),
	}
	header := Map(map[string]Value{"text": String(""), "max_items": Int(2), "max_bytes": Int(1024)})
	out, err := AggComposePrepared(items, header)
	if err != nil {
		t.Fatal(err)
	}
	members, _ := out.AsMap()
	text, _ := members["text"].AsString()
	used, _ := members["used"].AsInt()
	rest, _ := members["rest"].AsList()
	if used != 2 || len(rest) != 1 || rest[0] != items[2] {
		t.Fatalf("used/rest = %d/%#v", used, rest)
	}
	if !strings.Contains(text, "[runbook](https://yt.example/articles/example-latency)") || !strings.Contains(text, "![panel](attachment:panel.png)") {
		t.Fatalf("prepared links were changed: %q", text)
	}
	if strings.Contains(text, "\\[") || strings.HasPrefix(strings.Split(text, "\n")[2], "Aegis-") {
		t.Fatalf("composition escaped or retained a marker: %q", text)
	}
	if len(text)+commentMarkerReserve > 1024 {
		t.Fatalf("sink bound exceeded: %d", len(text)+commentMarkerReserve)
	}

	out, err = compileTransition(t, `agg_compose_prepared(["[runbook](https://example.test)"], "")`).Eval(nil)
	if err != nil {
		t.Fatal(err)
	}
	members, _ = out.AsMap()
	text, _ = members["text"].AsString()
	if text != "[runbook](https://example.test)" {
		t.Fatalf("CEL prepared composition = %q", text)
	}
}

func TestD175CallableNotAfterRoot(t *testing.T) {
	env, err := NewTransition()
	if err != nil {
		t.Fatal(err)
	}
	program, err := env.CompileImports(`not_after - event.at`, true, false)
	if err != nil {
		t.Fatal(err)
	}
	at := time.Date(2026, 11, 27, 1, 2, 3, 0, time.UTC)
	deadline, err := FromNative(at.Add(7 * time.Minute))
	if err != nil {
		t.Fatal(err)
	}
	event, err := FromNative(map[string]any{"at": at})
	if err != nil {
		t.Fatal(err)
	}
	out, err := program.Eval(Vars{RootNotAfter: deadline, "event": event})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := out.AsDuration(); !ok || got != 7*time.Minute {
		t.Fatalf("remaining deadline = %v, %v", got, ok)
	}
	nullProgram, err := env.CompileImports(`not_after == null`, true, false)
	if err != nil {
		t.Fatal(err)
	}
	out, err = nullProgram.Eval(Vars{RootNotAfter: Null()})
	if err != nil {
		t.Fatal(err)
	}
	if got, ok := out.AsBool(); !ok || !got {
		t.Fatalf("null not_after = %v, %v", got, ok)
	}
	if _, err := env.CompileImports(`not_after`, false, false); err == nil {
		t.Error("not_after leaked into a non-callable transition")
	}
}
