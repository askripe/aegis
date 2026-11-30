package youtrack

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/natsx"
	"github.com/askripe/aegis/internal/testnats"
)

// youtrackMsgs is the number of aegis.youtrack messages of stream AEGIS, read
// through the test's own server reads.
func youtrackMsgs(t *testing.T, s *testnats.Server) uint64 {
	t.Helper()
	var out struct {
		State struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
	}
	if err := s.JS("STREAM.INFO.AEGIS", map[string]any{"subjects_filter": Subject}, &out); err != nil {
		t.Fatalf("stream info: %v", err)
	}
	return out.State.Subjects[Subject]
}

// TestWebhookWiring verifies the real HTTP body boundary and publication result.
// See openspec/specs/reverse-channel/spec.md, RV-2.
func TestYouTrackTooLarge(t *testing.T) {
	s := testnats.Start(t) // the default max payload, 1 MiB
	lb := &logBuf{}
	c, err := natsx.Open(context.Background(), natsx.Config{
		URL:           s.URL(),
		User:          testnats.User,
		Password:      testnats.Password,
		Stream:        "AEGIS",
		KVBucket:      "aegis",
		RecordsBucket: "aegis_records",
		Logger:        lb.logger(),
	})
	if err != nil {
		t.Fatalf("Open: %v", err)
	}
	t.Cleanup(c.Close)
	srv := httptest.NewServer(newHandler(t, c.Bus(), lb.logger()))
	defer srv.Close()

	bodies := map[string]string{
		// 1048568 bytes: 8 bytes under 1 MiB; the Nats-Msg-Id header alone
		// adds more than 8 bytes.
		"just_under_1MiB": `"` + strings.Repeat("a", 1048566) + `"`,
		"2MiB":            `"` + strings.Repeat("a", 2<<20) + `"`,
	}
	n := 0
	for name, body := range bodies {
		t.Run(name, func(t *testing.T) {
			resp, err := http.Post(srv.URL+Path, "application/json", strings.NewReader(body))
			if err != nil {
				t.Fatalf("POST: %v", err)
			}
			b, _ := io.ReadAll(resp.Body)
			resp.Body.Close()
			if resp.StatusCode != 413 {
				t.Fatalf("status %d, want 413 (not 500)", resp.StatusCode)
			}
			wantPlain(t, 413, resp.Header.Get("Content-Type"), string(b))
			if m := youtrackMsgs(t, s); m != 0 {
				t.Fatalf("%d aegis.youtrack messages, want 0", m)
			}
			n++
			wantRefusedLines(t, lb, n, "413")
		})
	}
	for _, err := range logcheck.CheckAll(lb.String()) {
		t.Errorf("log line not in the IF-20 table: %v", err)
	}
}
