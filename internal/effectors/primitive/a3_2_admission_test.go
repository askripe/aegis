package primitive

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"
)

func TestPRIM22RotatedTokenRetryAdmission(t *testing.T) {
	newServer := func(t *testing.T) (*httptest.Server, *[][]byte, *int) {
		t.Helper()
		var mu sync.Mutex
		bodies := [][]byte{}
		requests := 0
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(r.Body)
			if err != nil {
				t.Error(err)
			}
			mu.Lock()
			bodies = append(bodies, body)
			requests++
			mu.Unlock()
			if r.Header.Get("Authorization") != "Bearer new-token" {
				w.Header().Set("X-Original-Unauthorized", "yes")
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			writeJSON(t, w, map[string]any{"id": "2-1"})
		}))
		t.Cleanup(server.Close)
		return server, &bodies, &requests
	}
	request := HTTPRequest{Method: http.MethodPost, Path: "/api/issues", RouteTemplate: "/api/issues", Body: []byte(`{"summary":"byte-identical"}`), ContentType: "application/json"}

	t.Run("Free token permits one byte-identical retry", func(t *testing.T) {
		server, bodies, requests := newServer(t)
		tokens := &testTokens{token: "old-token", next: "new-token"}
		client := testHTTPClient(t, server, tokens, false)
		acquisitions := 0
		ctx := WithHTTPRetryAcquirer(context.Background(), func(context.Context) bool {
			acquisitions++
			return true
		})
		response, failure := client.Do(ctx, request, YouTrackPageCap, time.Second)
		if failure != nil || response.Status != http.StatusOK {
			t.Fatalf("response=%#v failure=%#v", response, failure)
		}
		if *requests != 2 || acquisitions != 1 || tokens.reloads != 1 {
			t.Fatalf("requests=%d acquisitions=%d reloads=%d", *requests, acquisitions, tokens.reloads)
		}
		if len(*bodies) != 2 || !bytes.Equal((*bodies)[0], request.Body) || !bytes.Equal((*bodies)[1], request.Body) {
			t.Fatalf("request bodies changed between attempts: %q", *bodies)
		}
	})

	t.Run("Refusal returns original 401 without a second request", func(t *testing.T) {
		server, _, requests := newServer(t)
		tokens := &testTokens{token: "old-token", next: "new-token"}
		client := testHTTPClient(t, server, tokens, false)
		acquisitions := 0
		ctx := WithHTTPRetryAcquirer(context.Background(), func(context.Context) bool {
			acquisitions++
			return false
		})
		response, failure := client.Do(ctx, request, YouTrackPageCap, time.Second)
		if failure != nil {
			t.Fatal(failure)
		}
		requireFailure(t, ClassifyHTTP(response, request.Method, request.RouteTemplate, testNow), ClassUnauthorized, CodeHTTP401)
		if response.Header.Get("X-Original-Unauthorized") != "yes" {
			t.Fatal("the returned response is not the original 401")
		}
		if *requests != 1 || acquisitions != 1 || tokens.reloads != 1 {
			t.Fatalf("requests=%d acquisitions=%d reloads=%d", *requests, acquisitions, tokens.reloads)
		}
	})

	// F-902: the retry token is taken only after the reload showed a changed
	// token; a persistent 401 with an unchanged token spends nothing.
	t.Run("Unchanged token acquires nothing", func(t *testing.T) {
		server, _, requests := newServer(t)
		tokens := &testTokens{token: "same-token", next: "same-token"}
		client := testHTTPClient(t, server, tokens, false)
		acquisitions := 0
		ctx := WithHTTPRetryAcquirer(context.Background(), func(context.Context) bool {
			acquisitions++
			return true
		})
		response, failure := client.Do(ctx, request, YouTrackPageCap, time.Second)
		if failure != nil || response == nil || response.Status != http.StatusUnauthorized {
			t.Fatalf("response=%#v failure=%#v, want the original 401", response, failure)
		}
		if *requests != 1 || acquisitions != 0 || tokens.reloads != 1 {
			t.Fatalf("requests=%d acquisitions=%d reloads=%d, want 1/0/1", *requests, acquisitions, tokens.reloads)
		}
	})
}

func TestYouTrackLaterPagesUseOperationAdmission(t *testing.T) {
	page := make([]map[string]any, 100)
	for i := range page {
		page[i] = map[string]any{"id": "a", "name": "aegis-a.png", "size": 1, "mimeType": "image/png", "removed": false, "author": map[string]string{"login": "aegis-bot"}}
	}
	newServer := func(t *testing.T, requests *int) *httptest.Server {
		t.Helper()
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			*requests++
			if r.URL.Query().Get("$skip") == "0" {
				writeJSON(t, w, page)
				return
			}
			writeJSON(t, w, page[:1])
		}))
		t.Cleanup(server.Close)
		return server
	}

	t.Run("Exactly one acquisition between pages", func(t *testing.T) {
		requests := 0
		client := NewYouTrackClient(testHTTPClient(t, newServer(t, &requests), nil, false))
		client.SetOwnLogin("aegis-bot")
		acquisitions := 0
		ctx := WithPageAcquirer(context.Background(), func(context.Context) *Error {
			acquisitions++
			return nil
		})
		list, failure := client.ListAttachments(ctx, "ITI-1")
		if failure != nil || len(list.Items) != 101 || acquisitions != 1 || requests != 2 {
			t.Fatalf("items=%d requests=%d acquisitions=%d failure=%#v", len(list.Items), requests, acquisitions, failure)
		}
	})

	t.Run("Refusal leaves the next page unsent", func(t *testing.T) {
		requests := 0
		client := NewYouTrackClient(testHTTPClient(t, newServer(t, &requests), nil, false))
		client.SetOwnLogin("aegis-bot")
		ctx := WithPageAcquirer(context.Background(), func(context.Context) *Error {
			return Failure(ClassTransient, CodeRateLimited)
		})
		_, failure := client.ListAttachments(ctx, "ITI-1")
		requireFailure(t, failure, ClassTransient, CodeRateLimited)
		if requests != 1 {
			t.Fatalf("requests=%d, want only page zero", requests)
		}
	})
}
