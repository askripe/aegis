package main

import (
	"os"
	"path/filepath"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/logcheck"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/askripe/aegis/internal/testyt"
)

// listenerOnly is a procedures directory that holds only the YouTrack
// listener of procedures/now (no YouTrack step), written from the module's
// file as it is.
func listenerOnly(t *testing.T) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(nowDir(t), "youtrack.yaml"))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "youtrack.yaml"), b, 0o600); err != nil {
		t.Fatal(err)
	}
	return dir
}

// TestBinaryYouTrackStartup verifies that the configured client starts without
// probing YouTrack and requires no reverse-channel-specific configuration.
// See openspec/specs/ticketing/spec.md, YT-18.
// See openspec/specs/process-lifecycle/spec.md, RV-25.
func TestYouTrackClientStart(t *testing.T) {
	s := testnats.Start(t)
	yt := testyt.Start(t)
	dir := listenerOnly(t)
	str := func(v string) *string { return &v }

	for _, tc := range []struct {
		name     string
		youtrack string  // the youtrack section
		token    *string // nil = the valid token
		noToken  bool
		key      string // the key or variable the error names
		value    string // the value no line may hold ("" = none)
	}{
		{"base_url_missing", "youtrack:\n  other: x\n", nil, false, "youtrack.base_url", ""},
		{"section_missing", "", nil, false, "youtrack.base_url", ""},
		{"base_url_empty", "youtrack:\n  base_url: \"\"\n", nil, false, "youtrack.base_url", ""},
		{"base_url_spaces", "youtrack:\n  base_url: \"   \"\n", nil, false, "youtrack.base_url", ""},
		{"base_url_scheme", "youtrack:\n  base_url: ftp://secret-yt-cb24-1.invalid\n", nil, false, "youtrack.base_url", "secret-yt-cb24-1"},
		{"base_url_no_scheme", "youtrack:\n  base_url: secret-yt-cb24-2.invalid:9090\n", nil, false, "youtrack.base_url", "secret-yt-cb24-2"},
		{"base_url_no_host", "youtrack:\n  base_url: https://:9090/secret-yt-cb24-3\n", nil, false, "youtrack.base_url", "secret-yt-cb24-3"},
		{"token_missing", "youtrack:\n  base_url: " + yt.URL() + "\n", nil, true, "YOUTRACK_TOKEN", ""},
		{"token_empty", "youtrack:\n  base_url: " + yt.URL() + "\n", str(""), false, "YOUTRACK_TOKEN", ""},
		{"token_spaces", "youtrack:\n  base_url: " + yt.URL() + "\n", str("   "), false, "YOUTRACK_TOKEN", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cfg := writeConfigWith(t, s.URL(), "127.0.0.1:0", tc.youtrack, dir)
			c := startChild(t, childOpts{config: cfg, token: tc.token, noToken: tc.noToken})
			c.wantEnd(c.wait(20*time.Second), 1, "start failed")
			l := logcheck.Find(c.out.String(), "start failed")[0]
			if !strings.Contains(l.String("error"), tc.key+" ") {
				t.Fatalf("start failed line %v does not name %s", l.Fields, tc.key)
			}
			for _, v := range []string{tc.value, ytToken, testnats.Password} {
				if v != "" && strings.Contains(c.out.String(), v) {
					t.Fatalf("the output holds the value %q:\n%s", v, c.out)
				}
			}
			if c.count("NATS connected") != 0 || c.count("listening") != 0 {
				t.Fatalf("the core went on after the configuration error:\n%s", c.out)
			}
		})
	}

	t.Run("valid", func(t *testing.T) {
		for _, base := range []string{yt.URL(), strings.Replace(yt.URL(), "http://", "https://", 1)} {
			cfg := writeConfigWith(t, s.URL(), "127.0.0.1:0", "youtrack:\n  base_url: "+base+"\n", dir)
			c := startChild(t, childOpts{config: cfg})
			c.listenAddr()
			time.Sleep(200 * time.Millisecond)
			if n := len(yt.Requests()); n != 0 {
				t.Fatalf("the fake YouTrack server got %d requests at start, want none", n)
			}
			if strings.Contains(c.out.String(), ytToken) {
				t.Fatalf("the output holds the token:\n%s", c.out)
			}
			c.signal(syscall.SIGTERM)
			c.wantEnd(c.wait(20*time.Second), 0, "stopped")
		}
	})
}
