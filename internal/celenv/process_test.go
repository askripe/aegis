package celenv

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math"
	"net/url"
	"strings"
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/google/cel-go/common/types"
)

func compileTransition(t *testing.T, src string) *Program {
	t.Helper()
	env, err := NewTransition()
	if err != nil {
		t.Fatal(err)
	}
	program, err := env.CompileImports(src, true, false)
	if err != nil {
		t.Fatalf("compile %q: %v", src, err)
	}
	return program
}

func nativeValue(t *testing.T, value any) Value {
	t.Helper()
	out, err := FromNative(value)
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// Timestamp constructs a non-JSON CEL value for JSON encoding negative coverage.
func Timestamp(t time.Time) Value { return Value{v: types.Timestamp{Time: t}} }

func TestPRC23ProcessTransitionEnvironment(t *testing.T) {
	t.Run("window arithmetic", func(t *testing.T) {
		out, err := compileTransition(t, `string(timestamp("2026-11-22T10:00:00Z") - duration("30m"))`).Eval(nil)
		if err != nil {
			t.Fatal(err)
		}
		got, ok := out.AsString()
		if !ok || got != "2026-11-22T09:30:00Z" {
			t.Fatalf("got %q, %v", got, ok)
		}
	})

	t.Run("every added operator conversion macro and string function", func(t *testing.T) {
		expressions := []string{
			`size(sha256("x")) == 64`, `bytes("é") == b"\xc3\xa9"`, `"aé".substring(1) == "é"`,
			`json_kind(json_decode(b"{\"a\":1}")) == "object"`, `json_member_text("{\"a\":1}", "a") == "1"`,
			`has({"k":null}.k) && !has({"k":null}.missing)`,
			`5 - 7 == -2`, `-5 + 8 == 3`, `2 > 1`, `2 <= 2`, `3 * 4 == 12`,
			`7 / 2 == 3`, `7 % 4 == 3`, `2 in [1, 2, 3]`,
			`int("42") == 42`, `double("2.5") == 2.5`,
			`epoch_ms(timestamp("1970-01-01T00:00:01Z")) == 1000`,
			`duration("30m") + duration("30s") == duration("30m30s")`,
			`timestamp("2026-01-01T00:00:00Z") < timestamp("2026-01-02T00:00:00Z")`,
			`["a", "b"].join("-") == "a-b"`, `"a,b".split(",") == ["a", "b"]`,
			`"  x \t".trim() == "x"`, `"AbÆ".lowerAscii() == "abÆ"`,
			`"abcdef".startsWith("abc")`, `"abcdef".endsWith("def")`,
			`[1, 2, 3].map(x, x * 2) == [2, 4, 6]`,
			`[1, 2, 3].filter(x, x > 1) == [2, 3]`,
			`[1, 2, 3].exists(x, x == 2)`, `[1, 2, 3].all(x, x > 0)`,
			`[1, 2, 3].slice(1, 3) == [2, 3]`, `[1, 2, 3].slice(3, 3) == []`,
			`type({}) == map`, `type("") == string`, `type(true) == bool`, `type(1) == int`,
			`type([]) == list`, `type(1.5) == double`,
			`type(timestamp("2026-01-01T00:00:00Z")) == timestamp`,
			`type(duration("1s")) == duration`,
		}
		for _, src := range expressions {
			t.Run(src, func(t *testing.T) {
				out, err := compileTransition(t, src).Eval(nil)
				if err != nil {
					t.Fatal(err)
				}
				if ok, typed := out.AsBool(); !typed || !ok {
					t.Fatalf("expression is not true: %v", out)
				}
			})
		}
	})

	t.Run("slice out of range", func(t *testing.T) {
		for _, src := range []string{`[1, 2, 3].slice(0, 5)`, `[1, 2, 3].slice(-1, 2)`, `[1, 2, 3].slice(2, 1)`} {
			if _, err := compileTransition(t, src).Eval(nil); err == nil {
				t.Fatalf("%q did not fail", src)
			}
		}
	})

	t.Run("regular expression and every other surface rejected", func(t *testing.T) {
		for _, src := range []string{
			`"x".matches("x")`, `"x".upperAscii()`, `"abc".charAt(0)`,
			`[1].exists_one(x, x == 1)`, `[1].reverse()`,
			`now()`, `random()`, `uint(1)`, `type(b"x") == bytes`, `size([1], 2)`, `min(1, 2)`,
		} {
			env, err := NewTransition()
			if err != nil {
				t.Fatal(err)
			}
			if _, err := env.CompileImports(src, false, false); err == nil {
				t.Errorf("%q compiled outside the closed surface", src)
			}
		}
	})

	t.Run("fixed roots and callable params", func(t *testing.T) {
		env, err := NewTransition()
		if err != nil {
			t.Fatal(err)
		}
		if _, err := env.CompileImports(`params.x`, false, false); err == nil {
			t.Error("params was visible in a root transition")
		}
		if _, err := env.CompileImports(`clock.now()`, true, false); err == nil {
			t.Error("a clock root was visible")
		}
		if _, err := env.CompileImports(`params.x`, true, false); err != nil {
			t.Errorf("callable params rejected: %v", err)
		}
	})

	t.Run("one program evaluates concurrently with independent cost state", func(t *testing.T) {
		program := compileTransition(t, `settings.map(x, string(x * 2)).join("-")`)
		settings := nativeValue(t, []any{1, 2, 3})
		var wg sync.WaitGroup
		errors := make(chan error, 1)
		for worker := 0; worker < 16; worker++ {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for iteration := 0; iteration < 100; iteration++ {
					out, err := program.Eval(Vars{"settings": settings})
					if err != nil {
						select {
						case errors <- err:
						default:
						}
						return
					}
					text, ok := out.AsString()
					if !ok || text != "2-4-6" {
						select {
						case errors <- fmt.Errorf("unexpected concurrent result %v", out):
						default:
						}
						return
					}
				}
			}()
		}
		wg.Wait()
		close(errors)
		for err := range errors {
			t.Fatal(err)
		}
	})
}

func TestPRC23TwoVariableComprehensions(t *testing.T) {
	t.Run("map transforms and flatten", func(t *testing.T) {
		items := make([]any, 10000)
		for i := range items {
			items[i] = map[string]any{"key": fmt.Sprintf("cmd-%05d", i), "value": i}
		}
		vars := Vars{"settings": nativeValue(t, map[string]any{"items": items})}
		program := compileTransition(t, `settings.items.transformMapEntry(i, v, {v.key: v.value})`)
		out, err := program.Eval(vars)
		if err != nil {
			t.Fatal(err)
		}
		entries, ok := out.AsMap()
		if !ok || len(entries) != len(items) || entries["cmd-09999"] != Int(9999) {
			t.Fatalf("unexpected transformed map size or direct lookup: len=%d value=%v", len(entries), entries["cmd-09999"])
		}

		out, err = compileTransition(t, `settings.items.transformMapEntry(i, v, {v.key: v.value}).transformMap(k, v, k >= "cmd-09990", v * 2)`).Eval(vars)
		if err != nil {
			t.Fatal(err)
		}
		entries, ok = out.AsMap()
		if !ok || len(entries) != 10 || entries["cmd-09999"] != Int(19998) {
			t.Fatalf("unexpected filtered transformMap: %#v", entries)
		}

		out, err = compileTransition(t, `settings.items.transformMapEntry(i, v, {v.key: v.value}).transformList(k, v, k >= "cmd-09998", [k, string(v)]).flatten()`).Eval(vars)
		if err != nil {
			t.Fatal(err)
		}
		flattened, ok := out.AsList()
		if !ok || len(flattened) != 4 {
			t.Fatalf("unexpected transformList/flatten result: %v", out)
		}
		counts := map[string]int{}
		for _, value := range flattened {
			text, ok := value.AsString()
			if !ok {
				t.Fatalf("flatten produced a non-string: %v", value)
			}
			counts[text]++
		}
		for _, want := range []string{"cmd-09998", "9998", "cmd-09999", "9999"} {
			if counts[want] != 1 {
				t.Fatalf("flatten result lacks %q: %#v", want, counts)
			}
		}
	})

	t.Run("duplicate dynamic keys fail", func(t *testing.T) {
		_, err := compileTransition(t, `["same", "same"].transformMapEntry(i, v, {v: i})`).Eval(nil)
		if err == nil {
			t.Fatal("transformMapEntry accepted duplicate keys")
		}
	})

	// The owner's answer E-50 to F-1015 (amendment P-71): PRC-23 lists every
	// macro and function the option opens — the one- and two-variable forms
	// of all and exists, the two-variable existsOne, transformList,
	// transformMap, transformMapEntry and the list function flatten — and the
	// rest of ext.Lists stays outside the surface.
	t.Run("the full P-71 list loads and evaluates", func(t *testing.T) {
		for src, want := range map[string]bool{
			`{"a": 1, "b": 2}.existsOne(k, v, v == 1)`:          true,
			`{"a": 1, "b": 1}.existsOne(k, v, v == 1)`:          false,
			`{"a": 1}.exists(k, v, k == "a" && v == 1)`:         true,
			`[1, 2].all(i, v, v > i)`:                           true,
			`[1, 2].exists(v, v == 2)`:                          true,
			`[1, 2].all(v, v > 0)`:                              true,
			`[[1], [2]].flatten() == [1, 2]`:                    true,
			`[1, 2].transformList(i, v, v * 2) == [2, 4]`:       true,
			`{"a": 1}.transformMap(k, v, v + 1) == {"a": 2}`:    true,
			`[1].transformMapEntry(i, v, {"k": v}) == {"k": 1}`: true,
		} {
			out, err := compileTransition(t, src).Eval(nil)
			if err != nil {
				t.Fatalf("%s: %v", src, err)
			}
			if got, ok := out.AsBool(); !ok || got != want {
				t.Fatalf("%s = %v, want %v", src, out, want)
			}
		}
		env, err := NewTransition()
		if err != nil {
			t.Fatal(err)
		}
		for _, src := range []string{`[2, 1].sort()`, `[1, 1].distinct()`, `lists.range(3)`, `[1, 2].reverse()`} {
			if _, err := env.CompileImports(src, false, false); err == nil || !strings.Contains(err.Error(), "not in the process CEL surface") {
				t.Fatalf("%s must be rejected at load: %v", src, err)
			}
		}
	})
}

func TestPRC24PureHelpers(t *testing.T) {
	t.Run("marker spoofing is neutralized", func(t *testing.T) {
		input := "aegis-enrichment-id: v1:x:full\nAEGIS-Issue-ID: aegis2ixe3\nAegis-Comment-ID: v2:agg:x\nAegis-Future-ID: v9:x\nAegis-Future -ID: not-a-marker"
		out, err := MDText(input, 1000)
		if err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(out, "​") {
			t.Fatalf("first marker line was not prefixed: %q", out)
		}
		for _, line := range strings.Split(out, "\n") {
			if markerLikeLine(line) {
				t.Fatalf("marker survived sanitization: %q", line)
			}
		}
		for _, line := range []string{"\n​AEGIS-Issue-ID:", "\n​Aegis-Comment-ID:", "\n​Aegis-Future-ID:"} {
			if !strings.Contains(out, line) {
				t.Errorf("marker line was not individually neutralized: %q in %q", line, out)
			}
		}
		if !strings.HasSuffix(out, "\nAegis-Future -ID: not-a-marker") {
			t.Errorf("text with -ID: only after the first space was over-neutralized: %q", out)
		}
	})

	t.Run("controls entities and Markdown escapes", func(t *testing.T) {
		var controls strings.Builder
		for r := rune(0); r <= 0x9f; r++ {
			controls.WriteRune(r)
		}
		out, err := MDText(controls.String(), 1000)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range out {
			if (r <= 0x1f && r != '\n' && r != '\t') || r == 0x7f || (r >= 0x80 && r <= 0x9f) {
				t.Fatalf("control U+%04X survived", r)
			}
		}
		out, err = MDText("a\nb\tc", 1000)
		if err != nil || out != "a\nb\tc" {
			t.Fatalf("newline and tab were not preserved: %q, %v", out, err)
		}
		if _, err := MDText(string([]byte{0xff}), 1000); err == nil {
			t.Error("invalid UTF-8 was accepted")
		}
		out, err = MDText("&<>\\`*_{}[]()#+|~!", 1000)
		if err != nil {
			t.Fatal(err)
		}
		want := "&amp;&lt;&gt;\\\\\\`\\*\\_\\{\\}\\[\\]\\(\\)\\#\\+\\|\\~\\!"
		if out != want {
			t.Fatalf("escape mismatch\n got %q\nwant %q", out, want)
		}
	})

	t.Run("truncation is UTF-8 and escape safe", func(t *testing.T) {
		out, err := MDText(strings.Repeat(string(rune(0x44f)), 600), 101)
		if err != nil {
			t.Fatal(err)
		}
		if !utf8.ValidString(out) || len(out) != 101 || !strings.HasSuffix(out, "…") {
			t.Fatalf("unsafe truncation: bytes=%d suffix=%q", len(out), out[len(out)-3:])
		}
		if want := strings.Repeat("\u044f", 49) + "…"; out != want {
			t.Fatalf("truncation did not keep the longest safe prefix\n got %q\nwant %q", out, want)
		}
		out, err = MDText("abc*def", 7)
		if err != nil || out != "abc…" {
			t.Fatalf("split a backslash escape: %q, %v", out, err)
		}
		out, err = MDText("ab<cd", 7)
		if err != nil || out != "ab…" {
			t.Fatalf("split an entity: %q, %v", out, err)
		}
		if out, err := MDText("", 0); err != nil || out != "" {
			t.Fatalf("empty boundary: %q, %v", out, err)
		}
		for _, maxBytes := range []int64{-1, 0, 1, 2} {
			if _, err := MDText("xxx", maxBytes); err == nil {
				t.Errorf("max_bytes %d did not fail", maxBytes)
			}
		}
	})

	t.Run("explore link query and all byte values", func(t *testing.T) {
		value := nativeValue(t, map[string]any{"a": "b c"})
		encoded, err := JSONEncode(value)
		if err != nil {
			t.Fatal(err)
		}
		if got := URLQuery(encoded); got != "%7B%22a%22%3A%22b%20c%22%7D" {
			t.Fatalf("got %q", got)
		}
		all := make([]byte, 256)
		for i := range all {
			all[i] = byte(i)
		}
		escaped := URLQuery(string(all))
		decoded, err := url.PathUnescape(escaped)
		if err != nil || !bytes.Equal([]byte(decoded), all) {
			t.Fatalf("percent encoding did not round-trip: %v", err)
		}
		for i := 0; i < len(escaped); i++ {
			if escaped[i] == '%' && (escaped[i+1] > 'F' || escaped[i+2] > 'F') {
				t.Fatalf("lowercase hex in %q", escaped[i:i+3])
			}
		}
	})

	t.Run("timestamps JSON and hash", func(t *testing.T) {
		for _, n := range []int64{0, -1, 1, 1795430400123, math.MaxInt64, math.MinInt64} {
			if got := EpochMS(TSMS(n)); got != n {
				t.Errorf("epoch round-trip %d became %d", n, got)
			}
		}
		if TSMS(0).Location() != time.UTC {
			t.Error("ts_ms did not return UTC")
		}
		value := nativeValue(t, map[string]any{"z": int64(1), "a": map[string]any{"z": 2.5, "a": true}})
		encoded, err := JSONEncode(value)
		if err != nil || encoded != `{"a":{"a":true,"z":2.5},"z":1}` {
			t.Fatalf("canonical JSON: %q, %v", encoded, err)
		}
		if _, err := JSONEncode(Timestamp(time.Unix(0, 0))); err == nil {
			t.Error("timestamp acquired a non-JSON representation")
		}
		if got := Hex16("hello"); got != "2cf24dba5fb0a30e" {
			t.Fatalf("hex16 got %q", got)
		}
	})

	t.Run("issue marker parsed back", func(t *testing.T) {
		hash := strings.Repeat("a", 64)
		marker, err := AegisMarker("Issue", []Value{String(hash), Int(4868)})
		if err != nil || marker != "aegis2i"+hash+"e4868" {
			t.Fatalf("marker: %q, %v", marker, err)
		}
		token, ok := AegisIssueTokenParse(marker)
		if !ok || token.LinkHash != hash || token.Episode != 4868 {
			t.Fatalf("parsed token: %+v, %v", token, ok)
		}
		stringEpisode, err := AegisMarker("Issue", []Value{String(hash), String("4868")})
		if err != nil || stringEpisode != marker {
			t.Fatalf("string episode: %q, %v", stringEpisode, err)
		}
		for _, invalid := range []string{"", "aegis2i" + strings.ToUpper(hash) + "e1", marker + "x", "aegis2i" + hash + "e01"} {
			if _, ok := AegisIssueTokenParse(invalid); ok {
				t.Errorf("accepted invalid token %q", invalid)
			}
		}
		for _, parts := range [][]Value{{String("ABC"), Int(1)}, {String(hash), String("01")}, {String(hash), Int(-1)}, {String(hash)}} {
			if _, err := AegisMarker("Issue", parts); err == nil {
				t.Errorf("accepted invalid Issue parts: %v", parts)
			}
		}
	})

	t.Run("comment and enrichment grammar", func(t *testing.T) {
		comment, err := AegisMarker("Comment", []Value{String("agg"), String("yt_repeat-ITI.1")})
		if err != nil || comment != "v2:agg:yt_repeat-ITI.1" {
			t.Fatalf("comment: %q, %v", comment, err)
		}
		line, err := AegisMarkerLine("Comment", comment)
		if err != nil {
			t.Fatal(err)
		}
		parsed, ok := AegisMarkerParse(line)
		if !ok || parsed.Kind != "Comment" || parsed.Value != comment {
			t.Fatalf("parse: %+v, %v", parsed, ok)
		}
		enrichment, err := AegisMarker("Enrichment", []Value{String("abc"), String("full")})
		if err != nil || enrichment != "v1:abc:full" {
			t.Fatalf("enrichment: %q, %v", enrichment, err)
		}
		line, err = AegisMarkerLine("Enrichment", enrichment)
		if err != nil {
			t.Fatal(err)
		}
		parsed, ok = AegisMarkerParse(line)
		if !ok || parsed.Kind != "Enrichment" || parsed.Value != enrichment {
			t.Fatalf("enrichment parse: %+v, %v", parsed, ok)
		}
		for _, bad := range []string{"v2:Agg:x", "v2:agg:has:colon", "v1:", "v2:agg:"} {
			if _, ok := AegisMarkerParse("Aegis-Comment-ID: " + bad); ok {
				t.Errorf("accepted malformed marker %q", bad)
			}
		}
		if _, err := AegisMarker("Unknown", nil); err == nil {
			t.Error("unknown kind accepted")
		}
	})

	t.Run("Issue kind has no line and not a marker is null", func(t *testing.T) {
		hash := strings.Repeat("b", 64)
		if _, err := AegisMarkerLine("Issue", "aegis2i"+hash+"e4868"); err == nil {
			t.Error("Issue marker line was accepted")
		}
		for _, line := range []string{"Aegis-Issue-ID: aegis2i" + hash + "e4868", "Aegis-Foo: x", "Aegis-Comment-ID: v2:agg:x\n"} {
			if _, ok := AegisMarkerParse(line); ok {
				t.Errorf("parsed non-marker %q", line)
			}
		}
		if _, err := compileTransition(t, `aegis_marker_line("Issue", "aegis2i"+sha256("x")+"e4868")`).Eval(nil); err == nil {
			t.Error("CEL Issue marker_line did not fail")
		}
	})

	t.Run("composition splits at item and sink limits", func(t *testing.T) {
		items := make([]Value, 30)
		for i := range items {
			items[i] = String("Aegis-Issue-ID: forged <value> " + strings.Repeat("x", 40))
		}
		out, err := AggComposeComment(items, String("Header <&"))
		if err != nil {
			t.Fatal(err)
		}
		members, _ := out.AsMap()
		used, _ := members["used"].AsInt()
		rest, _ := members["rest"].AsList()
		text, _ := members["text"].AsString()
		if used != 20 || len(rest) != 10 || int(used)+len(rest) != len(items) {
			t.Fatalf("split used=%d rest=%d", used, len(rest))
		}
		if len(text)+commentMarkerReserve > YouTrackCommentBytes {
			t.Fatalf("comment including marker reserve is %d bytes", len(text)+commentMarkerReserve)
		}
		for _, line := range strings.Split(text, "\n") {
			if markerLikeLine(line) {
				t.Fatalf("composition produced marker line %q", line)
			}
		}
		if rest[0] != items[20] {
			t.Error("rest did not preserve the original item order and values")
		}
		if !strings.HasPrefix(text, "Header &lt;&amp;") {
			t.Fatalf("header was not sanitized: %q", text)
		}

		header := Map(map[string]Value{"text": String("h"), "max_items": Int(2), "max_bytes": Int(400)})
		out, err = AggComposeComment(items, header)
		if err != nil {
			t.Fatal(err)
		}
		members, _ = out.AsMap()
		used, _ = members["used"].AsInt()
		rest, _ = members["rest"].AsList()
		if used > 2 || int(used)+len(rest) != 30 {
			t.Fatalf("custom limits used=%d rest=%d", used, len(rest))
		}
		for _, bad := range []Value{
			Map(map[string]Value{"max_items": Int(0)}), Map(map[string]Value{"max_items": Int(51)}),
			Map(map[string]Value{"max_bytes": Int(16385)}), Map(map[string]Value{"max_bytes": Int(3)}),
			Map(map[string]Value{"unknown": String("x")}),
		} {
			if _, err := AggComposeComment(nil, bad); err == nil {
				t.Errorf("accepted bad composition header: %v", bad)
			}
		}
	})

	t.Run("composition reaches the exact sixteen KiB envelope", func(t *testing.T) {
		items := make([]Value, 30)
		for i := range items {
			items[i] = String(strings.Repeat("x", 2000))
		}
		out, err := AggComposeComment(items, String("h"))
		if err != nil {
			t.Fatal(err)
		}
		members, ok := out.AsMap()
		if !ok {
			t.Fatal("composition did not return a map")
		}
		text, _ := members["text"].AsString()
		used, _ := members["used"].AsInt()
		rest, _ := members["rest"].AsList()
		if used != 9 || len(rest) != 21 || int(used)+len(rest) != len(items) {
			t.Fatalf("byte split used=%d rest=%d", used, len(rest))
		}
		if len(text) != YouTrackCommentBytes-commentMarkerReserve || !strings.HasSuffix(text, "…") {
			t.Fatalf("composition used %d content bytes and did not truncate the last included item", len(text))
		}
		markerLine := "Aegis-Enrichment-ID: v1:" + strings.Repeat("x", 125)
		if total := len(text) + 1 + len(markerLine); total != YouTrackCommentBytes {
			t.Fatalf("comment plus newline and longest marker is %d bytes, want %d", total, YouTrackCommentBytes)
		}
		if rest[0] != items[used] {
			t.Error("rest did not begin with the first unsent original item")
		}
	})
}

func TestProcessHelperJSONMatchesNativeEncoding(t *testing.T) {
	input := []byte(`{"z":1,"a":{"x":2.0,"i":3},"dup":1,"dup":2}`)
	value, err := DecodeJSON(input)
	if err != nil {
		t.Fatal(err)
	}
	encoded, err := JSONEncode(value)
	if err != nil {
		t.Fatal(err)
	}
	var got any
	if err := json.Unmarshal([]byte(encoded), &got); err != nil {
		t.Fatal(err)
	}
	if encoded != `{"a":{"i":3,"x":2},"dup":2,"z":1}` {
		t.Fatalf("got %s", encoded)
	}
}
