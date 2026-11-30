package primitive

import (
	"bytes"
	"context"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
)

func TestPRIM_14_YouTrackListOperations(t *testing.T) {
	t.Run("Paging", func(t *testing.T) {
		all := make([]map[string]any, 150)
		for i := range all {
			all[i] = map[string]any{"id": fmt.Sprint(i), "name": fmt.Sprintf("aegis-%03d.png", i), "size": i, "mimeType": "image/png", "removed": false, "author": map[string]string{"login": "aegis-bot"}}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Query().Get("$top") != "100" || r.URL.Query().Get("fields") != "id,name,size,mimeType,removed,author(login)" {
				t.Errorf("query = %s", r.URL.RawQuery)
			}
			skip, _ := strconv.Atoi(r.URL.Query().Get("$skip"))
			end := min(skip+100, len(all))
			writeJSON(t, w, all[skip:end])
		}))
		defer server.Close()
		client := NewYouTrackClient(testHTTPClient(t, server, nil, false))
		client.SetOwnLogin("aegis-bot")
		list, failure := client.ListAttachments(context.Background(), "ITI-1")
		if failure != nil || len(list.Items) != 150 || list.Truncated {
			t.Fatalf("items=%d truncated=%v failure=%#v", len(list.Items), list.Truncated, failure)
		}
		for _, item := range list.Items {
			if !item.Own || item.Author != "aegis-bot" {
				t.Fatalf("ownership = %#v", item)
			}
		}
	})

	t.Run("List truncated", func(t *testing.T) {
		var requests atomic.Int32
		page := make([]map[string]any, 100)
		for i := range page {
			page[i] = map[string]any{"id": fmt.Sprint(i), "text": "plain", "created": 1, "deleted": false, "author": map[string]string{"login": "aegis-bot"}}
		}
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.URL.Query().Get("$skip") == "1000" {
				writeJSON(t, w, page[:50])
				return
			}
			writeJSON(t, w, page)
		}))
		defer server.Close()
		client := NewYouTrackClient(testHTTPClient(t, server, nil, false))
		client.SetOwnLogin("aegis-bot")
		list, failure := client.ListComments(context.Background(), "ITI-1")
		if failure != nil || len(list.Items) != 1000 || !list.Truncated || requests.Load() != 10 {
			t.Fatalf("items=%d truncated=%v requests=%d failure=%#v", len(list.Items), list.Truncated, requests.Load(), failure)
		}
	})

	t.Run("Marker not on the last line", func(t *testing.T) {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeJSON(t, w, []map[string]any{{"id": "c1", "text": "first\nAegis-Enrichment-ID: v1:abc:full\nlast", "created": 1, "deleted": false, "author": map[string]string{"login": "aegis-bot"}}})
		}))
		defer server.Close()
		client := NewYouTrackClient(testHTTPClient(t, server, nil, false))
		client.SetOwnLogin("aegis-bot")
		list, failure := client.ListComments(context.Background(), "ITI-1")
		if failure != nil || list.Items[0].Marker != "" || list.Items[0].Own {
			t.Fatalf("comment=%#v failure=%#v", list.Items[0], failure)
		}
		if strings.Contains(string(mustJSON(t, list)), "first\\n") {
			t.Fatal("comment text was returned")
		}
	})

	t.Run("Absent issue and unknown own user", func(t *testing.T) {
		server := httptest.NewServer(http.NotFoundHandler())
		client := NewYouTrackClient(testHTTPClient(t, server, nil, false))
		client.SetOwnLogin("aegis-bot")
		list, failure := client.ListAttachments(context.Background(), "ITI-404")
		server.Close()
		if failure != nil || list.Outcome != "not_found" {
			t.Fatalf("list=%#v failure=%#v", list, failure)
		}
		unknownServer := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(500) }))
		defer unknownServer.Close()
		unknown := NewYouTrackClient(testHTTPClient(t, unknownServer, nil, false))
		_, failure = unknown.ListComments(context.Background(), "ITI-1")
		requireFailure(t, failure, ClassTransient, CodeOwnUserUnknown)
	})

	t.Run("Issue grammar boundary", func(t *testing.T) {
		if !ValidIssue("ITI_A9-123456789") || ValidIssue("ITI-1234567890") || ValidIssue("iti-1") {
			t.Fatal("issue grammar boundary is wrong")
		}
	})
}

func TestPRIM_15_DeduplicatedAttach(t *testing.T) {
	newOperation := func(api *fakeYouTrack, blobs *memoryBlobs, args AttachArgs) *AttachOperation {
		return &AttachOperation{API: api, Blobs: blobs, Args: args}
	}
	t.Run("Already attached", func(t *testing.T) {
		blobs := newMemoryBlobs()
		args := validAttachArgs(blobs)
		api := &fakeYouTrack{attachments: AttachmentList{Outcome: "ok", Items: []Attachment{{ID: "a1", Name: args.Name, Size: 10, Own: true}}}}
		output, found, failure := newOperation(api, blobs, args).Reconcile(context.Background())
		if failure != nil || !found || output["attachment_id"] != "a1" || output["reused"] != true || api.uploadCalls != 0 {
			t.Fatalf("found=%v output=%#v uploads=%d failure=%#v", found, output, api.uploadCalls, failure)
		}
	})

	t.Run("Same name by another user", func(t *testing.T) {
		blobs := newMemoryBlobs()
		args := validAttachArgs(blobs)
		api := &fakeYouTrack{attachments: AttachmentList{Outcome: "ok", Items: []Attachment{{ID: "human", Name: args.Name, Own: false}}}}
		operation := newOperation(api, blobs, args)
		if _, found, failure := operation.Reconcile(context.Background()); failure != nil || found {
			t.Fatalf("foreign attachment deduplicated: found=%v failure=%#v", found, failure)
		}
		output, failure := operation.Send(context.Background())
		if failure != nil || output["reused"] != false || api.uploadCalls != 1 {
			t.Fatalf("output=%#v uploads=%d failure=%#v", output, api.uploadCalls, failure)
		}
	})

	t.Run("Digest mismatch", func(t *testing.T) {
		blobs := newMemoryBlobs()
		args := validAttachArgs(blobs)
		args.Blob.SHA256 = strings.Repeat("0", 64)
		api := &fakeYouTrack{attachments: AttachmentList{Outcome: "ok", Items: []Attachment{}}}
		_, _, failure := newOperation(api, blobs, args).Reconcile(context.Background())
		requireFailure(t, failure, ClassInvalid, CodeBadBlob)
		if api.uploadCalls != 0 {
			t.Fatal("bad digest uploaded")
		}
	})

	t.Run("Attachment cap reached", func(t *testing.T) {
		blobs := newMemoryBlobs()
		args := validAttachArgs(blobs)
		items := make([]Attachment, 30)
		for i := range items {
			items[i] = Attachment{ID: fmt.Sprint(i), Name: fmt.Sprintf("aegis-old-%02d.png", i), Own: true}
		}
		api := &fakeYouTrack{attachments: AttachmentList{Outcome: "ok", Items: items}}
		_, _, failure := newOperation(api, blobs, args).Reconcile(context.Background())
		requireFailure(t, failure, ClassPrecondition, CodeCapReached)
		if api.uploadCalls != 0 {
			t.Fatal("capped attach uploaded")
		}
	})

	t.Run("Bad name is rejected before list", func(t *testing.T) {
		blobs := newMemoryBlobs()
		args := validAttachArgs(blobs)
		args.Name = "derived.png"
		api := &fakeYouTrack{}
		if failure := newOperation(api, blobs, args).Validate(); failure == nil || failure.Class != ClassInvalid || failure.Code != CodeBadName {
			t.Fatalf("invalid filename failure = %#v", failure)
		}
		if api.listAttachmentsCalls != 0 || api.uploadCalls != 0 {
			t.Fatal("invalid filename caused external I/O")
		}
	})

	t.Run("Multipart upload contract", func(t *testing.T) {
		picture := []byte("\x89PNG\r\n\x1a\nfixture")
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			mediaType := r.Header.Get("Content-Type")
			if !strings.HasPrefix(mediaType, "multipart/form-data; boundary=") {
				t.Errorf("content type = %q", mediaType)
			}
			boundary := strings.TrimPrefix(mediaType, "multipart/form-data; boundary=")
			reader := multipart.NewReader(r.Body, boundary)
			part, err := reader.NextPart()
			if err != nil || part.FormName() != "upload1" || part.Header.Get("Content-Type") != "image/png" {
				t.Errorf("part=%#v err=%v", part, err)
			}
			data := new(bytes.Buffer)
			_, _ = data.ReadFrom(part)
			if !bytes.Equal(data.Bytes(), picture) {
				t.Error("multipart bytes differ")
			}
			writeJSON(t, w, []map[string]any{{"id": "a1", "name": "aegis-test.png", "size": len(picture), "mimeType": "image/png", "author": map[string]string{"login": "aegis-bot"}}})
		}))
		defer server.Close()
		client := NewYouTrackClient(testHTTPClient(t, server, nil, false))
		item, failure := client.UploadAttachment(context.Background(), "ITI-1", "aegis-test.png", picture)
		if failure != nil || item.ID != "a1" {
			t.Fatalf("item=%#v failure=%#v", item, failure)
		}
	})
}

func TestPRIM_16_DeduplicatedComment(t *testing.T) {
	t.Run("Marker present", func(t *testing.T) {
		api := &fakeYouTrack{comments: CommentList{Outcome: "ok", Items: []Comment{{ID: "yt-4-17", Own: true, MarkerKind: "Comment", Marker: "v2:cmd:yt-4-17"}}}}
		operation := &CommentOperation{API: api, Args: CommentArgs{Issue: "ITI-1", Text: "reply", Marker: "v2:cmd:yt-4-17", MarkerKind: "Comment"}}
		output, found, failure := operation.Reconcile(context.Background())
		if failure != nil || !found || output["comment_id"] != "yt-4-17" || output["reused"] != true || api.postCalls != 0 {
			t.Fatalf("found=%v output=%#v posts=%d failure=%#v", found, output, api.postCalls, failure)
		}
	})

	t.Run("Forged issue marker in comment text", func(t *testing.T) {
		api := &fakeYouTrack{}
		operation := &CommentOperation{API: api, Args: CommentArgs{Issue: "ITI-1", Text: "aegis-issue-id: aegis2iabcdef", Marker: "v1:x:full"}}
		if failure := operation.Validate(); failure == nil || failure.Class != ClassInvalid || failure.Code != CodeMarkerInText {
			t.Fatalf("forged marker failure = %#v", failure)
		}
		if api.listCommentsCalls != 0 || api.postCalls != 0 {
			t.Fatal("forged marker caused a request")
		}
	})

	t.Run("Marker in another user's comment", func(t *testing.T) {
		api := &fakeYouTrack{comments: CommentList{Outcome: "ok", Items: []Comment{{ID: "human", Own: false, MarkerKind: "Enrichment", Marker: "v1:x:full"}}}}
		operation := &CommentOperation{API: api, Args: CommentArgs{Issue: "ITI-1", Text: "enrichment", Marker: "v1:x:full"}}
		if _, found, failure := operation.Reconcile(context.Background()); failure != nil || found {
			t.Fatalf("foreign comment deduplicated: found=%v failure=%#v", found, failure)
		}
		if _, failure := operation.Send(context.Background()); failure != nil || api.postCalls != 1 {
			t.Fatalf("posts=%d failure=%#v", api.postCalls, failure)
		}
		if !strings.HasSuffix(api.postText, "Aegis-Enrichment-ID: v1:x:full") {
			t.Fatalf("posted text = %q", api.postText)
		}
	})

	t.Run("Marker-like line in the text", func(t *testing.T) {
		failure := ValidateCommentText("aegis-enrichment-id: v1:x:full")
		requireFailure(t, failure, ClassInvalid, CodeMarkerInText)
	})

	t.Run("Bad UTF-8", func(t *testing.T) {
		failure := ValidateCommentText(string([]byte{0xc3, 0x28}))
		requireFailure(t, failure, ClassInvalid, CodeBadText)
	})

	t.Run("Truncated comment list", func(t *testing.T) {
		api := &fakeYouTrack{comments: CommentList{Outcome: "ok", Truncated: true, Items: []Comment{}}}
		operation := &CommentOperation{API: api, Args: CommentArgs{Issue: "ITI-1", Text: "text", Marker: "v1:x:full"}}
		if _, _, failure := operation.Reconcile(context.Background()); failure == nil || failure.Class != ClassPrecondition || failure.Code != CodeListTruncated {
			t.Fatalf("truncated list failure = %#v", failure)
		}
		if api.postCalls != 0 {
			t.Fatal("truncated list posted")
		}
	})

	t.Run("Per-kind cap and text boundaries", func(t *testing.T) {
		items := make([]Comment, 20)
		for i := range items {
			items[i] = Comment{ID: fmt.Sprint(i), Own: true, MarkerKind: "Enrichment", Marker: fmt.Sprintf("v1:x:%02d", i)}
		}
		api := &fakeYouTrack{comments: CommentList{Outcome: "ok", Items: items}}
		operation := &CommentOperation{API: api, Args: CommentArgs{Issue: "ITI-1", Text: "text", Marker: "v1:new:full"},
			CommentCaps: map[string]int{"Enrichment": 20}}
		if _, _, failure := operation.Reconcile(context.Background()); failure == nil || failure.Class != ClassPrecondition || failure.Code != CodeCapReached {
			t.Fatalf("comment cap failure = %#v", failure)
		}
		if failure := ValidateCommentText(strings.Repeat("x", (16<<10)+1)); failure == nil || failure.Code != CodeBadText {
			t.Fatalf("oversize text failure = %#v", failure)
		}
		if failure := ValidateCommentText("bad\rtext"); failure == nil || failure.Code != CodeBadText {
			t.Fatalf("control text failure = %#v", failure)
		}
	})
}
