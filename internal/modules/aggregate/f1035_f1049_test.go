package aggregate

import (
	"strings"
	"testing"
	"time"
)

// F-1035, owner answer E-67 (option (a), P-131): a key that fails the EFR-27
// pattern (a character outside it, or longer than 128 characters) is refused
// by the runtime with invalid/args_schema before the aggregator runs; a key
// that matches it but whose aggregation key is empty or contains "=", or
// whose prefix is not the family, finishes invalid/bad_args in the
// definition. The definition's own length checks were unreachable and are
// removed.
func TestF1035AggregationKeyCodes(t *testing.T) {
	suite := newAggregateSuite(t)
	r := suite.rig(t)
	requireCode := func(t *testing.T, effects aggregateEffects, code string) {
		t.Helper()
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil ||
			effects.results[0].Error.Class != "invalid" || effects.results[0].Error.Code != code {
			t.Fatalf("reply = %#v, want one failed invalid/%s answer", effects.results, code)
		}
		requireNoCommands(t, effects)
	}
	withKey := func(key string) map[string]any {
		args := r.item("yt_slices", "ITI-1035", "slice:1", "x")
		args["key"] = key
		return args
	}
	t.Run("a key of 128 characters is accepted", func(t *testing.T) {
		key := "yt_slices:" + strings.Repeat("k", 118)
		if len(key) != 128 {
			t.Fatalf("key length %d", len(key))
		}
		if effects := r.add(withKey(key)); len(effects.results) != 0 {
			t.Fatalf("128-character key refused: %#v", effects.results)
		}
	})
	t.Run("a key of 129 characters gets args_schema from the runtime", func(t *testing.T) {
		requireCode(t, r.add(withKey("yt_slices:"+strings.Repeat("k", 119))), "args_schema")
	})
	t.Run("an aggregation key with = gets bad_args from the definition", func(t *testing.T) {
		requireCode(t, r.add(withKey("yt_slices:ITI=42")), "bad_args")
	})
	t.Run("an empty aggregation key gets bad_args from the definition", func(t *testing.T) {
		requireCode(t, r.add(withKey("yt_slices:")), "bad_args")
	})
	t.Run("a key with another family prefix gets bad_args from the definition", func(t *testing.T) {
		requireCode(t, r.add(withKey("yt_repeat:ITI-42")), "bad_args")
	})
}

// F-1049, owner answer E-66 (options (a)+(e), P-128): a family that composes
// with agg_compose_prepared (yt_slices) measures an item and a batch with
// md_prepared, as the helper composes it; a family with agg_compose_comment
// (yt_repeat) keeps md_text.
func TestF1049AggregatorMeasuresWithTheComposeHelper(t *testing.T) {
	suite := newAggregateSuite(t)
	underscores := strings.Repeat("_", 10000)
	t.Run("a prepared item whose md_text exceeds the bound is accepted and posted", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-prepared-")
		if effects := r.add(r.item("yt_slices", issue, "slice:1", underscores)); len(effects.results) != 0 {
			t.Fatalf("prepared item refused: %#v", effects.results)
		}
		r.advance(10 * time.Second)
		comment := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		if posted, _ := comment.Args["text"].(string); !strings.Contains(posted, underscores) {
			t.Fatalf("prepared item text not posted as composed (%d bytes)", len(posted))
		}
	})
	t.Run("two prepared items share one batch", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-prepared-batch-")
		first, second := strings.Repeat("_", 6000), strings.Repeat("*", 6000)
		for index, text := range []string{first, second} {
			effects := r.add(r.item("yt_slices", issue, "slice:"+string(rune('a'+index)), text))
			if len(effects.results) != 0 || len(effects.commands) != 0 {
				t.Fatalf("item %d: results %#v commands %d, want queued without a flush", index, effects.results, len(effects.commands))
			}
		}
		r.advance(10 * time.Second)
		comment := requireOneCommand(t, r.fire("flush"), "youtrack.comment")
		posted, _ := comment.Args["text"].(string)
		if !strings.Contains(posted, first) || !strings.Contains(posted, second) {
			t.Fatalf("the batch did not carry both prepared items (%d bytes)", len(posted))
		}
	})
	t.Run("a comment-family item whose md_text exceeds the bound is item_too_large", func(t *testing.T) {
		r := suite.rig(t)
		issue := r.unique("ITI-comment-")
		effects := r.add(r.item("yt_repeat", issue, "repeat:1", underscores))
		if len(effects.results) != 1 || effects.results[0].Status != "failed" || effects.results[0].Error == nil ||
			effects.results[0].Error.Class != "limit" || effects.results[0].Error.Code != "item_too_large" {
			t.Fatalf("reply = %#v, want limit/item_too_large", effects.results)
		}
	})
}
