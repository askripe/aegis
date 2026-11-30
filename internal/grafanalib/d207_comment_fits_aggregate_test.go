package grafanalib

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/celenv"
)

// postNote runs ticket_note with args, hands its comment to the real
// ticket_comment_once and the real aggregate (family yt_slices) and returns
// the composed text and the text of the youtrack.comment sink of the flush.
// It fails the test when the aggregator refuses the item at add.
func postNote(t *testing.T, args map[string]any) (string, string) {
	t.Helper()
	text := noteText(t, args)
	marker := args["params"].(map[string]any)["marker"].(string)
	comment := newModuleRig(t, "ticket_comment_once")
	commentArgs := libraryArgs(map[string]any{"ticket": "SRE-12", "text": text, "marker": marker})
	commentArgs["budget"] = map[string]any{"max_renders": int64(0)}
	comment.startAtDepth(t, commentArgs, 2)
	call := requireOneCommand(t, comment, "aggregate", "comment")
	aggregate := newLocalAggregateRig(t)
	if added := aggregate.add(t, call.Command); len(added.results) != 0 {
		t.Fatalf("aggregate refused the comment at add (text %d bytes): %#v", len(text), added.results[0].Error)
	}
	sink := oneSink(t, aggregate.fire(t, "flush"), "youtrack.comment")
	posted, _ := sink.Args["text"].(string)
	return text, posted
}

// requireAggregateFit checks the two measures of the aggregator on the
// comment text: the encoded item payload (AGG-2, 16384 bytes) and the text
// measured with md_prepared, the measure of a family that composes with
// agg_compose_prepared (owner answer E-66 to F-1049, (a)+(e)), against the
// family bound max_bytes − 150 (yt_slices ships 16384).
func requireAggregateFit(t *testing.T, text, marker string) {
	t.Helper()
	payload, err := json.Marshal(map[string]any{"text": text, "marker": marker})
	if err != nil {
		t.Fatal(err)
	}
	measured, err := celenv.MDPrepared(text, 65536)
	if err != nil {
		t.Fatal(err)
	}
	if len(payload) > 16384 || len(measured) > 16384-150 {
		t.Fatalf("comment of %d bytes: encoded payload %d bytes, md_prepared text %d bytes", len(text), len(payload), len(measured))
	}
}

// Owner answer E-66 to F-1049 ((a)+(e), P-128): ticket_note bounds the
// comment text so that the aggregator accepts it at add and it fits at flush;
// AGG-2 stays as written, and the text is measured with md_prepared as the
// yt_slices compose helper composes it, so a prepared text with characters
// md_text would escape again is not cut to half its size.
func TestD207TicketNoteCommentFitsAggregator(t *testing.T) {
	const marker = "Aegis-Enrichment-ID: v1:0123456789abcdef:full"
	const n = 16334
	big := func(items []any) map[string]any {
		args := noteArgs()
		params := args["params"].(map[string]any)
		params["max_comment_bytes"] = int64(16384)
		params["items"] = items
		return args
	}
	linesOf80 := strings.Repeat(strings.Repeat("z", 79)+"\n", n/80+1)[:n]
	escapes := strings.Repeat(`rate\(x\) &amp; `, n/16+1)[:n]
	degraded := []any{}
	for i := 0; i < 20; i++ {
		id := string(rune('a' + i))
		degraded = append(degraded, map[string]any{"id": "i" + id, "title": id + strings.Repeat(`\_`, 400), "text": strings.Repeat(`\(y\)`, 400),
			"note": strings.Repeat("n", 100), "link": "https://grafana.example/d/orders?a=1&b=" + id})
	}
	tests := []struct {
		name  string
		items []any
		least int
	}{
		{"single line", []any{map[string]any{"id": "q", "title": "Q", "text": strings.Repeat("y", n)}}, 16000},
		{"lines of 80 characters", []any{map[string]any{"id": "q", "title": "Q", "text": linesOf80}}, 15000},
		{"escaped markdown", []any{map[string]any{"id": "q", "title": "Q", "text": escapes}}, 8000},
		{"many degraded items", degraded, 8000},
		{"unescaped underscores", []any{map[string]any{"id": "q", "title": "Q", "text": strings.Repeat("_", n)}}, 16000},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			text, posted := postNote(t, big(test.items))
			t.Logf("comment %d bytes", len(text))
			requireAggregateFit(t, text, marker)
			if !strings.HasSuffix(text, truncationSuffix) {
				t.Fatalf("cut comment of %d bytes does not end with %q", len(text), truncationSuffix)
			}
			if len(text) < test.least {
				t.Fatalf("comment cut to %d bytes, want at least %d", len(text), test.least)
			}
			if !strings.Contains(posted, text[:len(text)-len(truncationSuffix)-64]) {
				t.Fatalf("posted comment does not carry the composed text")
			}
		})
	}
	t.Run("a comment that fits the aggregator is not cut further", func(t *testing.T) {
		text, _ := postNote(t, big([]any{map[string]any{"id": "q", "title": "Q", "text": strings.Repeat("y", 15000)}}))
		requireAggregateFit(t, text, marker)
		if strings.Contains(text, "(truncated)") || !strings.Contains(text, strings.Repeat("y", 15000)) {
			t.Fatalf("a fitting comment was cut (len %d)", len(text))
		}
	})
}

// F-1084: the note of the comment_limit branch names what the branch tests,
// the header alone against the bound that already leaves room for the marker.
func TestF1084CommentLimitNote(t *testing.T) {
	args := noteArgs()
	params := args["params"].(map[string]any)
	params["max_comment_bytes"] = int64(1024)
	params["header"].(map[string]any)["runbook_url"] = "https://yt.example/articles/" + strings.Repeat("r", 1500)
	r := newModuleRig(t, "ticket_note")
	r.start(t, args)
	requireNoCommands(t, r)
	if result := r.terminalResult(t); result.Error == nil || result.Error.Code != "comment_limit" {
		t.Fatalf("result = %#v", result)
	}
	if logs := r.logs.String(); !strings.Contains(logs, `"reason":"header and marker exceed limit"`) {
		t.Fatalf("comment_limit transition note not logged: %s", logs)
	}
}
