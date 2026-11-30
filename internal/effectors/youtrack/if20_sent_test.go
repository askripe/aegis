package youtrack

import (
	"context"
	"encoding/json"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effector"
)

type staticToken string

func (t staticToken) Token() string       { return string(t) }
func (staticToken) Reload() (bool, error) { return false, nil }

// TestIF20SentRecordOfProductionCommentPath drives the comment operation
// through youtrack.NewProcessor (the path the binary runs) and inspects the
// sent.<cmd_id> record that path writes: it holds the issue and the marker and
// neither the comment text nor the effector token (IF-20).
func TestIF20SentRecordOfProductionCommentPath(t *testing.T) {
	t.Run("Record holds identity without text or token", func(t *testing.T) {
		rig := newTestRig(t)
		const tokenValue = "perm:only-test-token-value"
		e := rig.effector(t, func(cfg *Config) {
			cfg.Tokens = staticToken(tokenValue)
		})
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("[]"))
		marker := "v2:command:if20"
		rig.server.Set(primitivePostCommentPath("ITI-1"), testAnswer(commentPostBody("c1", marker)))
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs(marker))
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK {
			t.Fatalf("comment results = %#v", results)
		}
		raw := rig.effects.value(t, "sent."+cmd.CmdID)
		sent, err := effector.DecodeSent(raw)
		if err != nil {
			t.Fatal(err)
		}
		if sent.Target != "youtrack" || sent.Op != "comment" || sent.CmdID != cmd.CmdID || sent.SendSeq != 1 {
			t.Fatalf("sent identity = %#v", sent)
		}
		if sent.Issue != "ITI-1" || sent.Marker != marker {
			t.Fatalf("sent record lost issue or marker: %#v", sent)
		}
		for _, forbidden := range []string{tokenValue, `"text"`, commentArgs(marker)["text"].(string)} {
			if strings.Contains(string(raw), forbidden) {
				t.Fatalf("sent record carries %q: %s", forbidden, raw)
			}
		}
		// The token does reach YouTrack as the Authorization header, so its
		// absence above is a property of the record, not of the test setup.
		posts := rig.server.RequestsOf(primitivePostCommentPath("ITI-1"))
		if len(posts) != 1 || !strings.Contains(posts[0].Header.Get("Authorization"), tokenValue) {
			t.Fatalf("comment post did not authenticate with the configured token: %+v", posts)
		}
		var wire map[string]any
		if err := json.Unmarshal(raw, &wire); err != nil {
			t.Fatal(err)
		}
		for _, member := range []string{"v", "target", "op", "cmd_id", "effect_key", "corr", "caller", "reply_to", "issue", "marker", "send_seq", "sent_at"} {
			if _, exists := wire[member]; !exists {
				t.Fatalf("sent record lacks %q: %s", member, raw)
			}
		}
	})
}
