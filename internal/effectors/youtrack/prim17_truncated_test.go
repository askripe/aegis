package youtrack

import (
	"context"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/testyt"
)

// foreignPage is one full 100-item page of comments by another author, so ten
// of them make PRIM-14's list truncated.
func foreignCommentPage(t *testing.T, page int) string {
	t.Helper()
	items := make([]any, 100)
	for i := range items {
		items[i] = map[string]any{"id": "h-" + itoa(page) + "-" + itoa(i), "text": "human note", "created": int64(page*100 + i + 1),
			"deleted": false, "author": map[string]any{"login": "human"}}
	}
	return jsonBody(t, items)
}

func foreignAttachmentPage(t *testing.T, page int) string {
	t.Helper()
	items := make([]any, 100)
	for i := range items {
		items[i] = map[string]any{"id": "h-" + itoa(page) + "-" + itoa(i), "name": "human-" + itoa(page) + "-" + itoa(i) + ".png",
			"size": 1, "mimeType": "image/png", "removed": false, "author": map[string]any{"login": "human"}}
	}
	return jsonBody(t, items)
}

func attachmentsPath(issue string, skip int) string {
	return uri("/api/issues/"+issue+"/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}, "$top": {"100"}, "$skip": {itoa(skip)}})
}

func sentSendSeq(t *testing.T, rig *testRig, cmdID string) int {
	t.Helper()
	entry, err := rig.effects.Get(context.Background(), "sent."+cmdID)
	if err != nil {
		t.Fatalf("sent.%s: %v", cmdID, err)
	}
	marker, decodeErr := effector.DecodeSent(entry.Value)
	if decodeErr != nil {
		t.Fatalf("DecodeSent: %v", decodeErr)
	}
	return marker.SendSeq
}

func TestPRIM_17_TruncatedReconciliationIsNotAMiss(t *testing.T) {
	t.Run("Comment sent then truncated list negatively acknowledges", func(t *testing.T) {
		rig := newTestRig(t)
		marker := "v2:cmd:trunc"
		own := map[string]any{"id": "c1", "text": "note\n" + primitive.MarkerLine("Comment", marker), "created": 1, "deleted": false, "author": map[string]any{"login": "aegis-bot"}}
		// Page 0: empty before the send, full and foreign at the first
		// reconciliation (with nine more full pages: truncated), then a short
		// page holding the own comment.
		rig.server.Set(primitiveCommentsPath("ITI-1", 0), testAnswer("[]"), testAnswer(foreignCommentPage(t, 0)), testAnswer(jsonBody(t, []any{own})))
		for page := 1; page < 10; page++ {
			rig.server.Set(primitiveCommentsPath("ITI-1", page*100), testAnswer(foreignCommentPage(t, page)))
		}
		postPath := primitivePostCommentPath("ITI-1")
		rig.server.Set(postPath, testyt.Answer{Body: commentPostBody("c1", marker), Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) { cfg.Client = boundOnly(20*time.Millisecond, primitivePostCommentPath("ITI-1")) })
		processor := rig.processor(t, e, "comment")
		cmd := rig.command(t, "comment", 1, commentArgs(marker))
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		second := rig.delivery(t, cmd, 2)
		if err := processor.Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		if results := rig.pub.results(t); len(results) != 0 {
			t.Fatalf("a truncated reconciliation list finished the command: %#v", results)
		}
		if acked, termed, naks := second.state(); acked != 0 || termed != 0 || len(naks) != 1 {
			t.Fatalf("truncated reconciliation acked=%d termed=%d naks=%v, want one NAK", acked, termed, naks)
		}
		if posts := rig.server.RequestsOf(postPath); len(posts) != 1 {
			t.Fatalf("a truncated list counted as a miss and repeated the post: %d posts", len(posts))
		}
		if seq := sentSendSeq(t, rig, cmd.CmdID); seq != 1 {
			t.Fatalf("send_seq=%d after a truncated list, want 1 (no repeat)", seq)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["comment_id"] != "c1" || results[0].Output["reused"] != true {
			t.Fatalf("results after the complete list = %#v, want one ok reused c1", results)
		}
		if posts := rig.server.RequestsOf(postPath); len(posts) != 1 {
			t.Fatalf("posts=%d, want the single original post", len(posts))
		}
	})

	t.Run("Attachment sent then truncated list negatively acknowledges", func(t *testing.T) {
		rig := newTestRig(t)
		data := []byte("loopback-png")
		ref := primitive.MakeBlobRef(primitive.BlobBucket, "picture", "image/png", data)
		blobs := &testBlobStore{object: primitive.BlobObject{Ref: ref, Data: data}}
		attached := map[string]any{"id": "a1", "name": "aegis-shot-1.png", "size": 12, "mimeType": "image/png", "removed": false, "author": map[string]any{"login": "aegis-bot"}}
		rig.server.Set(attachmentsPath("ITI-1", 0), testAnswer("[]"), testAnswer(foreignAttachmentPage(t, 0)), testAnswer(jsonBody(t, []any{attached})))
		for page := 1; page < 10; page++ {
			rig.server.Set(attachmentsPath("ITI-1", page*100), testAnswer(foreignAttachmentPage(t, page)))
		}
		postPath := uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}})
		rig.server.Set(postPath, testyt.Answer{Body: jsonBody(t, attached), Delay: 80 * time.Millisecond})
		e := rig.effector(t, func(cfg *Config) {
			cfg.Blobs = blobs
			cfg.Client = boundOnly(20*time.Millisecond, uri("/api/issues/ITI-1/attachments", map[string][]string{"fields": {"id,name,size,mimeType,removed,author(login)"}}))
		})
		processor := rig.processor(t, e, "attach")
		cmd := rig.command(t, "attach", 1, map[string]any{"issue": "ITI-1", "name": "aegis-shot-1.png", "blob": ref})
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 1)); err != nil {
			t.Fatal(err)
		}
		*rig.now = rig.now.Add(10 * time.Second)
		second := rig.delivery(t, cmd, 2)
		if err := processor.Handle(context.Background(), second); err != nil {
			t.Fatal(err)
		}
		if results := rig.pub.results(t); len(results) != 0 {
			t.Fatalf("a truncated attachment list finished the command: %#v", results)
		}
		if _, termed, naks := second.state(); termed != 0 || len(naks) != 1 {
			t.Fatalf("truncated attachment reconciliation termed=%d naks=%v, want one NAK", termed, naks)
		}
		if uploads := rig.server.RequestsOf(postPath); len(uploads) != 1 {
			t.Fatalf("a truncated list counted as a miss and repeated the upload: %d uploads", len(uploads))
		}
		*rig.now = rig.now.Add(10 * time.Second)
		if err := processor.Handle(context.Background(), rig.delivery(t, cmd, 3)); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusOK || results[0].Output["attachment_id"] != "a1" || results[0].Output["reused"] != true {
			t.Fatalf("results after the complete list = %#v, want one ok reused a1", results)
		}
	})

	t.Run("Truncated list before the send stays a precondition", func(t *testing.T) {
		// PRIM-16: a truncated pre-send list is precondition list_truncated and
		// nothing is posted; it finishes on that delivery, without a grace.
		rig := newTestRig(t)
		for page := 0; page < 10; page++ {
			rig.server.Set(primitiveCommentsPath("ITI-1", page*100), testAnswer(foreignCommentPage(t, page)))
		}
		postPath := primitivePostCommentPath("ITI-1")
		processor := rig.processor(t, rig.effector(t), "comment")
		cmd := rig.command(t, "comment", 1, commentArgs("v2:cmd:pre-trunc"))
		delivery := rig.delivery(t, cmd, 1)
		if err := processor.Handle(context.Background(), delivery); err != nil {
			t.Fatal(err)
		}
		results := rig.pub.results(t)
		if len(results) != 1 || results[0].Status != effector.StatusFailed || results[0].Error == nil ||
			results[0].Error.Class != effector.ClassPrecondition || results[0].Error.Code != primitive.CodeListTruncated {
			t.Fatalf("pre-send truncated list results = %#v, want one failed precondition list_truncated", results)
		}
		if _, termed, naks := delivery.state(); termed != 1 || len(naks) != 0 {
			t.Fatalf("pre-send truncated list termed=%d naks=%v, want a final result without NAK", termed, naks)
		}
		if posts := rig.server.RequestsOf(postPath); len(posts) != 0 {
			t.Fatalf("a truncated list permitted %d posts", len(posts))
		}
	})
}
