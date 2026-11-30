package primitive

import (
	"context"
	"regexp"
	"strings"
	"sync"
)

// WriteIdentity is the external semantic identity of one non-idempotent write.
type WriteIdentity struct {
	Target     string
	Op         string
	Issue      string
	Project    string
	Name       string
	Marker     string
	MarkerKind string
	ReplyTo    string
	RateKeys   []string
}

// WriteOperation implements operation-specific direct-read reconciliation and
// the actual non-idempotent send.
type WriteOperation interface {
	Validate() *Error
	Identity() WriteIdentity
	Reconcile(context.Context) (map[string]any, bool, *Error)
	Send(context.Context) (map[string]any, *Error)
}

var attachmentNamePattern = regexp.MustCompile(`^aegis-[a-z0-9-]{1,100}\.png$`)

// AttachArgs contains the caller-supplied semantic filename and PNG reference.
type AttachArgs struct {
	Issue string  `json:"issue"`
	Name  string  `json:"name"`
	Blob  BlobRef `json:"blob"`
}

// AttachOperation lists/deduplicates before verifying the blob and uploading.
type AttachOperation struct {
	API   YouTrackAPI
	Blobs BlobStore
	Args  AttachArgs

	mu      sync.Mutex
	data    []byte
	prepare bool
}

func (o *AttachOperation) Validate() *Error {
	if !ValidIssue(o.Args.Issue) {
		return Failure(ClassInvalid, CodeBadArgs)
	}
	if !attachmentNamePattern.MatchString(o.Args.Name) {
		return Failure(ClassInvalid, CodeBadName)
	}
	if o.Args.Blob.Bucket != BlobBucket || o.Args.Blob.ContentType != "image/png" {
		return Failure(ClassInvalid, CodeBadBlob)
	}
	return nil
}

func (o *AttachOperation) Identity() WriteIdentity {
	return WriteIdentity{Target: "youtrack", Op: "attach", Issue: o.Args.Issue, Name: o.Args.Name, RateKeys: []string{"youtrack.write"}}
}

func (o *AttachOperation) Reconcile(ctx context.Context) (map[string]any, bool, *Error) {
	list, failure := o.API.ListAttachments(ctx, o.Args.Issue)
	if failure != nil {
		return nil, false, failure
	}
	if list.Outcome == "not_found" {
		return nil, false, Failure(ClassPrecondition, CodeIssueNotFound)
	}
	if list.Truncated {
		return nil, false, Failure(ClassPrecondition, CodeListTruncated)
	}
	count := 0
	for _, item := range list.Items {
		if item.Removed || !item.Own {
			continue
		}
		if item.Name == o.Args.Name {
			return map[string]any{"attachment_id": item.ID, "name": item.Name, "size": item.Size, "reused": true}, true, nil
		}
		if attachmentNamePattern.MatchString(item.Name) {
			count++
		}
	}
	data, failure := VerifyPNGReference(ctx, o.Blobs, o.Args.Blob)
	if failure != nil {
		return nil, false, failure
	}
	if count >= 30 {
		return nil, false, Failure(ClassPrecondition, CodeCapReached)
	}
	o.mu.Lock()
	o.data = data
	o.prepare = true
	o.mu.Unlock()
	return nil, false, nil
}

func (o *AttachOperation) Send(ctx context.Context) (map[string]any, *Error) {
	o.mu.Lock()
	data, prepared := o.data, o.prepare
	o.mu.Unlock()
	if !prepared {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	item, failure := o.API.UploadAttachment(ctx, o.Args.Issue, o.Args.Name, data)
	if failure != nil {
		return nil, failure
	}
	return map[string]any{"attachment_id": item.ID, "name": o.Args.Name, "size": len(data), "reused": false}, nil
}

// CommentArgs supports the enrichment v1 and command/closure/aggregate v2 kinds.
type CommentArgs struct {
	Issue      string `json:"issue"`
	Text       string `json:"text"`
	Marker     string `json:"marker"`
	MarkerKind string `json:"marker_kind,omitempty"`
}

// CommentOperation implements last-line ownership, per-kind caps, and posting.
type CommentOperation struct {
	API         YouTrackAPI
	Args        CommentArgs
	CommentCaps map[string]int
}

func (o *CommentOperation) kind() string {
	if o.Args.MarkerKind == "" {
		return "Enrichment"
	}
	return o.Args.MarkerKind
}

func (o *CommentOperation) Validate() *Error {
	if !ValidIssue(o.Args.Issue) {
		return Failure(ClassInvalid, CodeBadArgs)
	}
	if !ValidateMarker(o.kind(), o.Args.Marker) {
		return Failure(ClassInvalid, CodeBadMarker)
	}
	return ValidateCommentText(o.Args.Text)
}

func (o *CommentOperation) Identity() WriteIdentity {
	return WriteIdentity{Target: "youtrack", Op: "comment", Issue: o.Args.Issue, Marker: o.Args.Marker,
		MarkerKind: o.kind(), RateKeys: []string{"youtrack.write"}}
}

func (o *CommentOperation) Reconcile(ctx context.Context) (map[string]any, bool, *Error) {
	list, failure := o.API.ListComments(ctx, o.Args.Issue)
	if failure != nil {
		return nil, false, failure
	}
	if list.Outcome == "not_found" {
		return nil, false, Failure(ClassPrecondition, CodeIssueNotFound)
	}
	if list.Truncated {
		return nil, false, Failure(ClassPrecondition, CodeListTruncated)
	}
	kind := o.kind()
	count := 0
	for _, item := range list.Items {
		if item.Deleted || !item.Own || item.MarkerKind != kind {
			continue
		}
		if item.Marker == o.Args.Marker {
			return map[string]any{"comment_id": item.ID, "reused": true}, true, nil
		}
		if item.Marker != "" {
			count++
		}
	}
	cap := 20
	if configured := o.CommentCaps[kind]; configured >= 20 && configured <= 200 {
		cap = configured
	}
	if count >= cap {
		return nil, false, Failure(ClassPrecondition, CodeCapReached)
	}
	return nil, false, nil
}

func (o *CommentOperation) Send(ctx context.Context) (map[string]any, *Error) {
	text := o.Args.Text
	if text != "" && !strings.HasSuffix(text, "\n") {
		text += "\n"
	}
	text += MarkerLine(o.kind(), o.Args.Marker)
	item, failure := o.API.PostComment(ctx, o.Args.Issue, text)
	if failure != nil {
		return nil, failure
	}
	return map[string]any{"comment_id": item.ID, "reused": false}, nil
}

func DecodeAttachArgs(data []byte) (AttachArgs, *Error) {
	var args AttachArgs
	if failure := decodeStrict(data, &args); failure != nil {
		return AttachArgs{}, failure
	}
	return args, nil
}

func DecodeCommentArgs(data []byte) (CommentArgs, *Error) {
	var args CommentArgs
	if failure := decodeStrict(data, &args); failure != nil {
		return CommentArgs{}, failure
	}
	return args, nil
}
