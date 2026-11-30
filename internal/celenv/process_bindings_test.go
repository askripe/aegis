package celenv

import (
	"crypto/sha256"
	"encoding/hex"
	"strings"
	"testing"
)

func TestPRC24HelpersThroughCEL(t *testing.T) {
	t.Run("text query time JSON and hash bindings", func(t *testing.T) {
		for _, test := range []struct{ src, want string }{
			{`md_text("aegis-comment-id: v2:agg:x <&", 1000)`, "​aegis-comment-id: v2:agg:x &lt;&amp;"},
			{`url_query(json_encode({"a":"b c"}))`, "%7B%22a%22%3A%22b%20c%22%7D"},
			{`hex16("hello")`, "2cf24dba5fb0a30e"},
			{`json_encode({"z":1,"a":2})`, `{"a":2,"z":1}`},
			{`aegis_marker("Comment", ["agg", 17])`, "v2:agg:17"},
			{`aegis_marker("Enrichment", ["h", "full"])`, "v1:h:full"},
			{`aegis_marker_line("Comment", "v2:agg:x")`, "Aegis-Comment-ID: v2:agg:x"},
		} {
			out, err := compileTransition(t, test.src).Eval(nil)
			if err != nil {
				t.Errorf("%s: %v", test.src, err)
				continue
			}
			got, ok := out.AsString()
			if !ok || got != test.want {
				t.Errorf("%s: got %q, want %q", test.src, got, test.want)
			}
		}
		out, err := compileTransition(t, `epoch_ms(ts_ms(-1))`).Eval(nil)
		if err != nil {
			t.Fatal(err)
		}
		if n, ok := out.AsInt(); !ok || n != -1 {
			t.Fatalf("timestamp binding: %v", out)
		}
	})

	t.Run("marker parse maps and nulls", func(t *testing.T) {
		sum := sha256.Sum256([]byte("x"))
		wantHash := hex.EncodeToString(sum[:])
		out, err := compileTransition(t, `aegis_issue_token_parse(aegis_marker("Issue", [sha256("x"), 4868]))`).Eval(nil)
		if err != nil {
			t.Fatal(err)
		}
		members, ok := out.AsMap()
		if !ok {
			t.Fatal("issue parse did not return a map")
		}
		episode, _ := members["episode"].AsInt()
		linkHash, _ := members["link_hash"].AsString()
		if len(linkHash) != 64 || linkHash != wantHash || episode != 4868 {
			t.Fatalf("issue map: %v", members)
		}
		out, err = compileTransition(t, `aegis_marker_parse(aegis_marker_line("Enrichment", "v1:h:full"))`).Eval(nil)
		if err != nil {
			t.Fatal(err)
		}
		members, ok = out.AsMap()
		if !ok {
			t.Fatal("line parse did not return a map")
		}
		kind, _ := members["kind"].AsString()
		value, _ := members["value"].AsString()
		if kind != "Enrichment" || value != "v1:h:full" {
			t.Fatalf("line map: %v", members)
		}
		for _, src := range []string{`aegis_marker_parse("Aegis-Foo: x")`, `aegis_issue_token_parse("bad")`} {
			out, err := compileTransition(t, src).Eval(nil)
			if err != nil || !out.IsNull() {
				t.Errorf("%s: %v, %v", src, out, err)
			}
		}
	})

	t.Run("aggregation accepts strings maps payloads and scalars", func(t *testing.T) {
		out, err := compileTransition(t, `agg_compose_comment([{"text":"a"},{"payload":{"x":1}},42,true,{"meta":true}], "h")`).Eval(nil)
		if err != nil {
			t.Fatal(err)
		}
		members, _ := out.AsMap()
		used, _ := members["used"].AsInt()
		rest, _ := members["rest"].AsList()
		text, _ := members["text"].AsString()
		plain := strings.ReplaceAll(text, "\\", "")
		if used != 5 || len(rest) != 0 || !strings.Contains(plain, `{"x":1}`) || !strings.Contains(plain, "42") || !strings.Contains(plain, "true") || !strings.Contains(plain, `{"meta":true}`) {
			t.Fatalf("composition: %v", members)
		}
	})

	t.Run("wrong argument types are evaluation errors", func(t *testing.T) {
		for _, src := range []string{
			`md_text(1, 10)`, `md_text("x", "1")`, `url_query(1)`, `epoch_ms(1)`, `ts_ms("1")`,
			`aegis_marker(1, [])`, `aegis_marker("Issue", 1)`, `aegis_marker_line(1, "x")`,
			`aegis_marker_parse(1)`, `aegis_issue_token_parse(1)`,
			`agg_compose_comment(1, "h")`, `agg_compose_comment([], 1)`,
		} {
			env, err := NewTransition()
			if err != nil {
				t.Fatal(err)
			}
			program, compileErr := env.CompileImports(src, false, false)
			if compileErr != nil {
				continue
			}
			if _, err := program.Eval(nil); err == nil {
				t.Errorf("%s did not fail", src)
			}
		}
		if _, err := compileTransition(t, `json_encode(ts_ms(0))`).Eval(nil); err == nil {
			t.Error("json_encode(timestamp) did not fail")
		}
	})
}

func TestPRC24HelperNegativeBoundaries(t *testing.T) {
	if got := truncateEscaped("abc", 0); got != "" {
		t.Fatalf("zero truncation: %q", got)
	}
	for _, test := range []struct {
		kind  string
		parts []Value
	}{
		{"Comment", []Value{String("Agg"), String("x")}},
		{"Comment", []Value{String("agg"), String("has:colon")}},
		{"Comment", []Value{String("agg")}},
		{"Enrichment", nil},
		{"Enrichment", []Value{Bool(true)}},
		{"Enrichment", []Value{String(strings.Repeat("x", 126))}},
	} {
		if _, err := AegisMarker(test.kind, test.parts); err == nil {
			t.Errorf("accepted %s parts %v", test.kind, test.parts)
		}
	}
	if _, err := AegisMarkerLine("Enrichment", "v2:agg:x"); err == nil {
		t.Error("accepted a v2 value for Enrichment")
	}
	if _, err := AegisMarkerLine("Other", "v1:x"); err == nil {
		t.Error("accepted an unknown marker line kind")
	}
	if _, ok := AegisIssueTokenParse("aegis2i" + strings.Repeat("a", 64) + "e999999999999999999999999"); ok {
		t.Error("accepted an overflowing episode")
	}
	for _, header := range []Value{
		Map(map[string]Value{"text": String("x"), "header": String("y")}),
		Map(map[string]Value{"text": Int(1)}),
		Map(map[string]Value{"max_items": String("2")}),
		Map(map[string]Value{"max_bytes": String("400")}),
	} {
		if _, err := AggComposeComment(nil, header); err == nil {
			t.Errorf("accepted invalid header: %v", header)
		}
	}

	maxComment, err := AegisMarker("Comment", []Value{String(strings.Repeat("m", 24)), String(strings.Repeat("i", 100))})
	if err != nil || len(maxComment) != 128 {
		t.Fatalf("maximum Comment marker length = %d, %v", len(maxComment), err)
	}
	if _, err := AegisMarker("Comment", []Value{String(strings.Repeat("m", 25)), String("x")}); err == nil {
		t.Error("accepted an overlong Comment module")
	}
	if _, err := AegisMarker("Comment", []Value{String("agg"), String(strings.Repeat("i", 101))}); err == nil {
		t.Error("accepted an overlong Comment id")
	}
	maxEnrichment, err := AegisMarker("Enrichment", []Value{String(strings.Repeat("x", 125))})
	if err != nil || len(maxEnrichment) != 128 {
		t.Fatalf("maximum Enrichment marker length = %d, %v", len(maxEnrichment), err)
	}
	if _, err := AegisMarkerLine("Enrichment", maxEnrichment); err != nil {
		t.Fatalf("maximum Enrichment marker line rejected: %v", err)
	}
}
