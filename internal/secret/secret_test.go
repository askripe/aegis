package secret_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/secret"
)

func tokenFile(t *testing.T, content []byte) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "token")
	if err := os.WriteFile(path, content, 0o600); err != nil {
		t.Fatal(err)
	}
	return path
}

func newTokenSource(t *testing.T, env, path string, logger *slog.Logger, opts secret.Options) *secret.Source {
	t.Helper()
	s, err := secret.NewSource("youtrack.token_file", env, path, logger, opts)
	if err != nil {
		t.Fatalf("NewSource: %v", err)
	}
	return s
}

func TestSecretSourceRotationAndValidation(t *testing.T) {
	t.Run("environment is read once", func(t *testing.T) {
		s := newTokenSource(t, "environment-token", "", nil, secret.Options{})
		if got := s.Token(); got != "environment-token" {
			t.Fatalf("Token = %q", got)
		}
		if changed, err := s.Reload(); changed || err != nil {
			t.Fatalf("environment Reload = %v, %v", changed, err)
		}
	})

	t.Run("missing environment", func(t *testing.T) {
		for _, value := range []string{"", "   "} {
			_, err := secret.NewSource("YOUTRACK_TOKEN", value, "", nil, secret.Options{})
			if !errors.Is(err, secret.ErrInvalid) || !strings.Contains(err.Error(), "YOUTRACK_TOKEN") {
				t.Fatalf("NewSource(%q) error = %v", value, err)
			}
		}
	})

	t.Run("file wins over environment", func(t *testing.T) {
		path := tokenFile(t, []byte("file-token\n"))
		s := newTokenSource(t, "environment-token", path, nil, secret.Options{})
		if got := s.Token(); got != "file-token" {
			t.Fatalf("Token = %q, want file token", got)
		}
	})

	t.Run("rotation is visible on next token call", func(t *testing.T) {
		path := tokenFile(t, []byte("old-token"))
		s := newTokenSource(t, "environment-token", path, nil, secret.Options{})
		if err := os.WriteFile(path, []byte("new-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := s.Token(); got != "new-token" {
			t.Fatalf("Token after replacement = %q", got)
		}
	})

	t.Run("inode change is detected with unchanged timestamp", func(t *testing.T) {
		path := tokenFile(t, []byte("old-token"))
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		s := newTokenSource(t, "", path, nil, secret.Options{})
		replacement := filepath.Join(filepath.Dir(path), "replacement")
		if err := os.WriteFile(replacement, []byte("new-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(replacement, info.ModTime(), info.ModTime()); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, path); err != nil {
			t.Fatal(err)
		}
		if got := s.Token(); got != "new-token" {
			t.Fatalf("Token after inode replacement = %q", got)
		}
	})

	t.Run("periodic reread detects unchanged metadata", func(t *testing.T) {
		path := tokenFile(t, []byte("old-token"))
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		now := time.Unix(1_800_000_000, 0)
		var mu sync.Mutex
		clock := func() time.Time {
			mu.Lock()
			defer mu.Unlock()
			return now
		}
		s := newTokenSource(t, "", path, nil, secret.Options{Now: clock})
		if err := os.WriteFile(path, []byte("new-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(path, info.ModTime(), info.ModTime()); err != nil {
			t.Fatal(err)
		}
		if got := s.Token(); got != "old-token" {
			t.Fatalf("Token changed before periodic read: %q", got)
		}
		mu.Lock()
		now = now.Add(31 * time.Second)
		mu.Unlock()
		if got := s.Token(); got != "new-token" {
			t.Fatalf("Token after periodic read = %q", got)
		}
	})

	t.Run("immediate reload reports change", func(t *testing.T) {
		path := tokenFile(t, []byte("old-token"))
		s := newTokenSource(t, "", path, nil, secret.Options{})
		if err := os.WriteFile(path, []byte("new-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		changed, err := s.Reload()
		if err != nil || !changed || s.Token() != "new-token" {
			t.Fatalf("Reload = %v, %v, Token %q", changed, err, s.Token())
		}
		changed, err = s.Reload()
		if err != nil || changed {
			t.Fatalf("unchanged Reload = %v, %v", changed, err)
		}
	})

	t.Run("background watcher stops and observes replacement", func(t *testing.T) {
		path := tokenFile(t, []byte("old-token"))
		s := newTokenSource(t, "", path, nil, secret.Options{StatInterval: 5 * time.Millisecond})
		ctx, cancel := context.WithCancel(context.Background())
		done := make(chan struct{})
		go func() {
			s.Run(ctx)
			close(done)
		}()
		if err := os.WriteFile(path, []byte("new-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		deadline := time.Now().Add(2 * time.Second)
		for s.Token() != "new-token" && time.Now().Before(deadline) {
			time.Sleep(5 * time.Millisecond)
		}
		cancel()
		select {
		case <-done:
		case <-time.After(time.Second):
			t.Fatal("Run did not stop after cancellation")
		}
		if got := s.Token(); got != "new-token" {
			t.Fatalf("watcher Token = %q", got)
		}
	})

	t.Run("invalid initial files", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			content []byte
		}{
			{"empty", nil},
			{"newline only", []byte("\n")},
			{"multiple lines", []byte("first\nsecond\n")},
			{"two trailing newlines", []byte("token\n\n")},
			{"carriage return", []byte("token\r\n")},
			{"over 4 KiB", bytes.Repeat([]byte("x"), secret.MaxTokenBytes+1)},
			{"invalid UTF-8", []byte{0xff, 0xfe}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				path := tokenFile(t, tc.content)
				_, err := secret.NewSource("youtrack.token_file", "secret-environment", path, nil, secret.Options{})
				if !errors.Is(err, secret.ErrInvalid) {
					t.Fatalf("error = %v", err)
				}
				for _, canary := range []string{"first", "second", "secret-environment", string(bytes.Repeat([]byte("x"), 20))} {
					if canary != "" && strings.Contains(err.Error(), canary) {
						t.Fatalf("error %q contains file or environment content %q", err, canary)
					}
				}
			})
		}
	})

	t.Run("4 KiB boundary", func(t *testing.T) {
		path := tokenFile(t, bytes.Repeat([]byte("x"), secret.MaxTokenBytes))
		s := newTokenSource(t, "", path, nil, secret.Options{})
		if len(s.Token()) != secret.MaxTokenBytes {
			t.Fatalf("valid 4 KiB token length = %d", len(s.Token()))
		}
	})

	t.Run("relative and unreadable paths", func(t *testing.T) {
		if _, err := secret.NewSource("youtrack.token_file", "", "relative", nil, secret.Options{}); !errors.Is(err, secret.ErrInvalid) {
			t.Fatalf("relative path error = %v", err)
		}
		missing := filepath.Join(t.TempDir(), "missing")
		if _, err := secret.NewSource("youtrack.token_file", "", missing, nil, secret.Options{}); !errors.Is(err, secret.ErrInvalid) {
			t.Fatalf("missing path error = %v", err)
		}
	})
}

func TestIF20SecretSafeReloadLogs(t *testing.T) {
	var logs bytes.Buffer
	logger := slog.New(slog.NewJSONHandler(&logs, nil))
	path := tokenFile(t, []byte("last-good-secret"))
	s := newTokenSource(t, "environment-secret", path, logger, secret.Options{})
	if err := os.WriteFile(path, []byte("bad-first-line\nbad-second-line"), 0o600); err != nil {
		t.Fatal(err)
	}
	changed, err := s.Reload()
	if err == nil || changed {
		t.Fatalf("invalid Reload = %v, %v", changed, err)
	}
	if got := s.Token(); got != "last-good-secret" {
		t.Fatalf("invalid reload replaced last good token: %q", got)
	}
	lines := strings.Split(strings.TrimSpace(logs.String()), "\n")
	if len(lines) != 1 {
		t.Fatalf("log lines = %d, want one JSON object", len(lines))
	}
	var record map[string]any
	if err := json.Unmarshal([]byte(lines[0]), &record); err != nil {
		t.Fatalf("log is not JSON: %v", err)
	}
	if record["level"] != "WARN" || record["msg"] != "token reload failed" || record["key"] != "youtrack.token_file" {
		t.Fatalf("warning record = %+v", record)
	}
	for _, canary := range []string{"last-good-secret", "environment-secret", "bad-first-line", "bad-second-line"} {
		if strings.Contains(logs.String(), canary) || strings.Contains(err.Error(), canary) {
			t.Fatalf("warning or error exposed %q: logs %q, error %v", canary, logs.String(), err)
		}
	}
}
