package primitive

import (
	"bytes"
	"context"
	"encoding/json"
	"image"
	"image/color"
	"image/png"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
)

var testNow = time.Date(2026, 11, 24, 12, 0, 0, 0, time.UTC)

// grafanaRetry is the retry policy every Grafana operation manifest carries
// (cmd/aegis grafanaOperations: max_attempts 5, backoff 2 s, backoff_max
// 60 s), the effective retry of a command that sets none (EFC-8).
var grafanaRetry = effector.Retry{MaxAttempts: 5, Backoff: 2 * time.Second, BackoffMax: 60 * time.Second}

// retryDelay asks the binary's EFC-8 delay function, effector.RetryDelay
// (called by the effector processor for every negatively acknowledged
// delivery), for the delay of a primitive failure. The adapters hand the
// primitive class, code and Retry-After hint to the processor unchanged
// (cmd/aegis convertPrimitiveError, youtrack convertError), so only those
// fields are carried over.
func retryDelay(failure *Error, attempt int, retry effector.Retry, notAfter time.Time) (time.Duration, bool) {
	var converted *effector.Error
	if failure != nil {
		converted = &effector.Error{Class: effector.ErrorClass(failure.Class), Code: failure.Code, Message: failure.Code, RetryAfter: failure.RetryAfter}
	}
	return effector.RetryDelay(converted, attempt, retry, testNow, notAfter)
}

type testTokens struct {
	mu      sync.Mutex
	token   string
	next    string
	reloads int
}

func (s *testTokens) Token() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.token
}
func (s *testTokens) Reload() (bool, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.reloads++
	if s.next == "" || s.next == s.token {
		return false, nil
	}
	s.token = s.next
	return true, nil
}

func testHTTPClient(t *testing.T, server *httptest.Server, tokens TokenSource, grafana bool) *HTTPClient {
	t.Helper()
	client, err := NewHTTPClient(HTTPConfig{BaseURL: server.URL, Tokens: tokens, GrafanaOnly: grafana, Now: func() time.Time { return testNow }})
	if err != nil {
		t.Fatalf("NewHTTPClient: %v", err)
	}
	return client
}

func testGrafana(t *testing.T, server *httptest.Server, aliases map[string]string, blobs BlobStore, gates *GateSet) *GrafanaService {
	return &GrafanaService{HTTP: testHTTPClient(t, server, &testTokens{token: "grafana-secret"}, true),
		OrgID: 1, RenderScale: 1, Datasources: aliases, Blobs: blobs, Gates: gates, Now: func() time.Time { return testNow }}
}

func mustJSON(t *testing.T, value any) []byte {
	t.Helper()
	data, err := json.Marshal(value)
	if err != nil {
		t.Fatalf("json.Marshal: %v", err)
	}
	return data
}

func writeJSON(t *testing.T, writer http.ResponseWriter, value any) {
	t.Helper()
	writer.Header().Set("Content-Type", "application/json")
	if _, err := writer.Write(mustJSON(t, value)); err != nil {
		t.Errorf("write JSON: %v", err)
	}
}

func requireFailure(t *testing.T, failure *Error, class Class, code string) {
	t.Helper()
	if failure == nil {
		t.Fatalf("expected %s/%s, got success", class, code)
	}
	if failure.Class != class || failure.Code != code {
		t.Fatalf("failure = %s/%s, want %s/%s (%v)", failure.Class, failure.Code, class, code, failure)
	}
	if !failure.Validate() {
		t.Fatalf("failure is outside effective taxonomy: %#v", failure)
	}
}

func int64Pointer(value int64) *int64       { return &value }
func float64Pointer(value float64) *float64 { return &value }

type memoryBlobs struct {
	mu      sync.Mutex
	objects map[string]BlobObject
	puts    int
}

func newMemoryBlobs() *memoryBlobs       { return &memoryBlobs{objects: make(map[string]BlobObject)} }
func blobKey(bucket, name string) string { return bucket + "/" + name }
func (s *memoryBlobs) Get(_ context.Context, bucket, name string) (BlobObject, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	object, ok := s.objects[blobKey(bucket, name)]
	if !ok {
		return BlobObject{}, ErrObjectNotFound
	}
	object.Data = bytes.Clone(object.Data)
	return object, nil
}
func (s *memoryBlobs) Put(_ context.Context, bucket, name, contentType string, data []byte) (BlobRef, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.puts++
	reference := MakeBlobRef(bucket, name, contentType, data)
	s.objects[blobKey(bucket, name)] = BlobObject{Ref: reference, Data: bytes.Clone(data)}
	return reference, nil
}
func (s *memoryBlobs) add(reference BlobRef, data []byte) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.objects[blobKey(reference.Bucket, reference.Name)] = BlobObject{Ref: reference, Data: bytes.Clone(data)}
}
func (s *memoryBlobs) putCount() int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.puts
}

func makePNG(t *testing.T, width, height int) []byte {
	t.Helper()
	img := image.NewRGBA(image.Rect(0, 0, width, height))
	img.Set(0, 0, color.RGBA{R: 1, G: 2, B: 3, A: 255})
	var buffer bytes.Buffer
	if err := png.Encode(&buffer, img); err != nil {
		t.Fatalf("png.Encode: %v", err)
	}
	return buffer.Bytes()
}

type fakeYouTrack struct {
	mu sync.Mutex

	attachments   AttachmentList
	comments      CommentList
	attachmentErr *Error
	commentErr    *Error
	uploadErr     *Error
	postErr       *Error
	uploaded      Attachment
	posted        Comment

	listAttachmentsCalls int
	listCommentsCalls    int
	uploadCalls          int
	postCalls            int
	uploadName           string
	uploadData           []byte
	postText             string
	postHook             func()
}

func (f *fakeYouTrack) ListAttachments(context.Context, string) (AttachmentList, *Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listAttachmentsCalls++
	return f.attachments, f.attachmentErr
}
func (f *fakeYouTrack) ListComments(context.Context, string) (CommentList, *Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.listCommentsCalls++
	return f.comments, f.commentErr
}
func (f *fakeYouTrack) UploadAttachment(_ context.Context, _, name string, data []byte) (Attachment, *Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.uploadCalls++
	f.uploadName = name
	f.uploadData = bytes.Clone(data)
	if f.uploadErr != nil {
		return Attachment{}, f.uploadErr
	}
	item := f.uploaded
	if item.ID == "" {
		item.ID = "a-new"
	}
	if item.Name == "" {
		item.Name = name
	}
	if item.Size == 0 {
		item.Size = int64(len(data))
	}
	return item, nil
}
func (f *fakeYouTrack) PostComment(_ context.Context, _, text string) (Comment, *Error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.postCalls++
	f.postText = text
	if f.postHook != nil {
		f.postHook()
	}
	if f.postErr != nil {
		return Comment{}, f.postErr
	}
	item := f.posted
	if item.ID == "" {
		item.ID = "c-new"
	}
	return item, nil
}
func validAttachArgs(blobs *memoryBlobs) AttachArgs {
	data := []byte("\x89PNG\r\n\x1a\nfixture")
	reference := MakeBlobRef(BlobBucket, "render/fixture.png", "image/png", data)
	blobs.add(reference, data)
	return AttachArgs{Issue: "ITI-1", Name: "aegis-3f2a9c01d4e5b6a7-latency.png", Blob: reference}
}
