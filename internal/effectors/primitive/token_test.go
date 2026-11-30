package primitive

import (
	"bytes"
	"context"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestPRIM_19_TokenSources(t *testing.T) {
	t.Run("Rotation", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte("old-token\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		source, err := NewTokenSource("youtrack.token_file", "", path, nil, TokenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if source.Token() != "old-token" {
			t.Fatalf("initial token = %q", source.Token())
		}
		if err := os.WriteFile(path, []byte("new-token-longer\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if got := source.Token(); got != "new-token-longer" {
			t.Fatalf("rotated token = %q", got)
		}
	})

	t.Run("Bad file", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte("last-valid-token"), 0o600); err != nil {
			t.Fatal(err)
		}
		var logs bytes.Buffer
		logger := slog.New(slog.NewTextHandler(&logs, nil))
		source, err := NewTokenSource("youtrack.token_file", "", path, logger, TokenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, nil, 0o600); err != nil {
			t.Fatal(err)
		}
		if changed, err := source.Reload(); err == nil || changed {
			t.Fatalf("empty reload changed=%v err=%v", changed, err)
		}
		if got := source.Token(); got != "last-valid-token" {
			t.Fatalf("last valid token = %q", got)
		}
		if !strings.Contains(logs.String(), "youtrack.token_file") || strings.Contains(logs.String(), "last-valid-token") {
			t.Fatalf("unsafe warning = %q", logs.String())
		}
	})

	t.Run("Environment is captured once and file wins", func(t *testing.T) {
		t.Setenv("PRIMITIVE_TEST_TOKEN", "first-environment")
		source, err := NewTokenSource("GRAFANA_TOKEN", os.Getenv("PRIMITIVE_TEST_TOKEN"), "", nil, TokenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		t.Setenv("PRIMITIVE_TEST_TOKEN", "changed-environment")
		if source.Token() != "first-environment" {
			t.Fatal("environment source reread its variable")
		}
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte("file-token\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		preferred, err := NewTokenSource("GRAFANA_TOKEN", "environment-token", path, nil, TokenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if preferred.Token() != "file-token" {
			t.Fatalf("preferred token = %q", preferred.Token())
		}
	})

	t.Run("Invalid replacements retain valid token", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte("valid"), 0o600); err != nil {
			t.Fatal(err)
		}
		source, err := NewTokenSource("grafana.token_file", "", path, nil, TokenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		for _, invalid := range [][]byte{[]byte("two\nlines"), bytes.Repeat([]byte("x"), 4097), {0xc3, 0x28}} {
			if err := os.WriteFile(path, invalid, 0o600); err != nil {
				t.Fatal(err)
			}
			if _, err := source.Reload(); err == nil {
				t.Fatalf("invalid content %q accepted", invalid)
			}
			if source.Token() != "valid" {
				t.Fatal("invalid replacement displaced valid token")
			}
		}
	})

	t.Run("Concurrent token reads and reload", func(t *testing.T) {
		path := filepath.Join(t.TempDir(), "token")
		if err := os.WriteFile(path, []byte("before"), 0o600); err != nil {
			t.Fatal(err)
		}
		source, err := NewTokenSource("GRAFANA_TOKEN", "", path, nil, TokenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(path, []byte("after-rotation"), 0o600); err != nil {
			t.Fatal(err)
		}
		var wait sync.WaitGroup
		for i := 0; i < 16; i++ {
			wait.Add(1)
			go func() {
				defer wait.Done()
				_, _ = source.Reload()
				if source.Token() != "after-rotation" {
					t.Errorf("token = %q", source.Token())
				}
			}()
		}
		wait.Wait()
	})
}

func TestPRIM_22_AuthenticationFailures(t *testing.T) {
	t.Run("Persistent 401", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(401)
		}))
		defer server.Close()
		tokens := &testTokens{token: "same-token"}
		client := testHTTPClient(t, server, tokens, true)
		response, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/search", RouteTemplate: "/api/search"}, GrafanaJSONCap, time.Second)
		if failure != nil {
			t.Fatal(failure)
		}
		failure = ClassifyHTTP(response, http.MethodGet, "/api/search", testNow)
		requireFailure(t, failure, ClassUnauthorized, CodeHTTP401)
		if requests.Load() != 1 || tokens.reloads != 1 {
			t.Fatalf("requests=%d reloads=%d", requests.Load(), tokens.reloads)
		}
	})

	t.Run("Rotated token", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			requests.Add(1)
			if r.Header.Get("Authorization") != "Bearer new-token" {
				w.WriteHeader(401)
				return
			}
			writeJSON(t, w, []any{})
		}))
		defer server.Close()
		tokens := &testTokens{token: "old-token", next: "new-token"}
		grafana := &GrafanaService{HTTP: testHTTPClient(t, server, tokens, true), Now: func() time.Time { return testNow }}
		output, failure := grafana.Search(context.Background(), SearchArgs{})
		if failure != nil || output["outcome"] != "empty" || requests.Load() != 2 || tokens.reloads != 1 {
			t.Fatalf("output=%#v failure=%#v requests=%d reloads=%d", output, failure, requests.Load(), tokens.reloads)
		}
	})

	t.Run("Second 401 after rotation is final", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(401)
		}))
		defer server.Close()
		tokens := &testTokens{token: "old-token", next: "new-token"}
		client := testHTTPClient(t, server, tokens, true)
		response, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/search", RouteTemplate: "/api/search"}, GrafanaJSONCap, time.Second)
		if failure != nil {
			t.Fatal(failure)
		}
		requireFailure(t, ClassifyHTTP(response, http.MethodGet, "/api/search", testNow), ClassUnauthorized, CodeHTTP401)
		if requests.Load() != 2 || tokens.reloads != 1 {
			t.Fatalf("requests=%d reloads=%d", requests.Load(), tokens.reloads)
		}
	})

	t.Run("Oversized authentication bodies preserve status", func(t *testing.T) {
		for _, test := range []struct {
			status int
			code   string
		}{{status: http.StatusUnauthorized, code: CodeHTTP401}, {status: http.StatusForbidden, code: CodeHTTP403}} {
			t.Run(strconv.Itoa(test.status), func(t *testing.T) {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					w.WriteHeader(test.status)
					_, _ = w.Write(bytes.Repeat([]byte("x"), GrafanaJSONCap+1))
				}))
				defer server.Close()
				grafana := &GrafanaService{HTTP: testHTTPClient(t, server, &testTokens{token: "same-token"}, true), Now: func() time.Time { return testNow }}
				_, failure := grafana.Search(context.Background(), SearchArgs{})
				requireFailure(t, failure, ClassUnauthorized, test.code)
			})
		}
	})

	t.Run("Own-user authentication failure is not transient", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(http.StatusUnauthorized)
		}))
		defer server.Close()
		tokens := &testTokens{token: "same-token"}
		client := NewYouTrackClient(testHTTPClient(t, server, tokens, false))
		_, failure := client.OwnLogin(context.Background())
		requireFailure(t, failure, ClassUnauthorized, CodeHTTP401)
		if requests.Load() != 1 || tokens.reloads != 1 {
			t.Fatalf("requests=%d reloads=%d", requests.Load(), tokens.reloads)
		}
	})

	t.Run("Forbidden", func(t *testing.T) {
		var requests atomic.Int32
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			requests.Add(1)
			w.WriteHeader(403)
		}))
		defer server.Close()
		tokens := &testTokens{token: "token"}
		client := testHTTPClient(t, server, tokens, true)
		response, failure := client.Do(context.Background(), HTTPRequest{Method: http.MethodGet, Path: "/api/search", RouteTemplate: "/api/search"}, GrafanaJSONCap, time.Second)
		if failure != nil {
			t.Fatal(failure)
		}
		requireFailure(t, ClassifyHTTP(response, http.MethodGet, "/api/search", testNow), ClassUnauthorized, CodeHTTP403)
		if requests.Load() != 1 || tokens.reloads != 0 {
			t.Fatalf("requests=%d reloads=%d", requests.Load(), tokens.reloads)
		}
	})
}
