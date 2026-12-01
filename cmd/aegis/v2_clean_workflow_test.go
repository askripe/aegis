package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/config"
	"github.com/askripe/aegis/internal/ingress"
	"github.com/askripe/aegis/internal/registry"
	"github.com/askripe/aegis/internal/store"
	"github.com/askripe/aegis/internal/testnats"
	"github.com/nats-io/nats.go/jetstream"
)

type cleanWorkflowYouTrack struct {
	mu                   sync.Mutex
	issues               map[string]map[string]any
	comments             map[string][]map[string]any
	creates              int
	recoveredSearch      bool
	respondToFirstCreate bool
}

func (yt *cleanWorkflowYouTrack) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	yt.mu.Lock()
	defer yt.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	var response any
	switch r.URL.Path {
	case "/api/users/me":
		response = map[string]any{"login": "aegis-bot"}
	case "/api/admin/projects/OPS/customFields":
		response = []any{map[string]any{"field": map[string]any{"name": "Aegis ID"}}}
	case "/api/admin/projects/OPS":
		response = map[string]any{"id": "project-1"}
	case "/api/issues":
		if r.Method == http.MethodPost {
			var issue map[string]any
			if json.NewDecoder(r.Body).Decode(&issue) != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			yt.creates++
			name := fmt.Sprintf("OPS-%d", yt.creates)
			issue["id"] = fmt.Sprintf("1-%d", yt.creates)
			issue["idReadable"] = name
			issue["created"] = time.Now().UnixMilli()
			issue["project"] = map[string]any{"shortName": "OPS"}
			issue["reporter"] = map[string]any{"login": "aegis-bot"}
			yt.issues[name] = issue
			if yt.creates == 1 && !yt.respondToFirstCreate {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
			response = issue
		} else {
			matched := make([]map[string]any, 0)
			query := r.URL.Query().Get("query")
			for _, issue := range yt.issues {
				for _, rawField := range issue["customFields"].([]any) {
					field := rawField.(map[string]any)
					marker, ok := field["value"].(string)
					if field["name"] == "Aegis ID" && ok && strings.Contains(query, marker) {
						matched = append(matched, issue)
						yt.recoveredSearch = true
					}
				}
			}
			response = matched
		}
	default:
		subpath, ok := strings.CutPrefix(r.URL.Path, "/api/issues/")
		issueID, tail, _ := strings.Cut(subpath, "/")
		issue := yt.issues[issueID]
		if !ok || issue == nil {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		switch tail {
		case "":
			response = issue
		case "comments":
			if r.Method == http.MethodPost {
				var comment map[string]any
				if json.NewDecoder(r.Body).Decode(&comment) != nil {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				comment["id"] = fmt.Sprintf("4-%d", len(yt.comments[issueID])+1)
				comment["created"] = time.Now().UnixMilli()
				comment["author"] = map[string]any{"login": "aegis-bot"}
				yt.comments[issueID] = append(yt.comments[issueID], comment)
				response = comment
			} else {
				response = append([]map[string]any{}, yt.comments[issueID]...)
			}
		default:
			w.WriteHeader(http.StatusNotFound)
			return
		}
	}
	_ = json.NewEncoder(w).Encode(response)
}

type cleanLink struct {
	State   string `json:"state"`
	Ticket  string `json:"ticket"`
	Episode string `json:"episode"`
}

type cleanGrafanaTransport struct {
	host     string
	local    http.RoundTripper
	upstream http.RoundTripper
}

func (transport cleanGrafanaTransport) RoundTrip(request *http.Request) (*http.Response, error) {
	if request.URL.Scheme == "https" && request.URL.Host == transport.host {
		return transport.local.RoundTrip(request)
	}
	return transport.upstream.RoundTrip(request)
}

func cleanEnrichmentProcedures(t *testing.T, upstreamURL string) string {
	t.Helper()
	root := t.TempDir()
	if err := os.CopyFS(root, os.DirFS(filepath.Join("..", "..", "procedures"))); err != nil {
		t.Fatal(err)
	}
	settings := fmt.Sprintf(`enabled: true
links: {grafana_base: %q, runbook_prefixes: []}
render: {mode: disabled, size: l}
defaults:
  window: {before: 1h, after: 15m, after_cap: 15m, max: 24h}
  repeat: {min_interval: 30m, max_slices: 5, on_closed: finish, first_firing_max_age: 1h}
  limits: {run_timeout: 4m, comment_timeout: 3m, max_renders: 6, max_renders_total: 30, max_items: 12, max_comment_bytes: 16384, max_series: 10, max_log_lines: 50, max_alerts: 30}
families:
  clean:
    vars: {}
    required_vars: []
    items:
      - id: availability
        query: {datasource: vm, kind: metrics_range, title: Local availability, template: 'up{ {{selector}} }', matchers: [namespace]}
profiles:
  - name: clean
    extends: clean
    match: [{alertnames: [CleanInstallAlert]}]
    scope: {clusters: [local], namespaces: [test], nonprod: queries_only}
runbooks:
  - {runbook: local-availability, catalog_id: local-up, alertnames: [CleanInstallAlert], profile: clean}
pilot: {profiles: [clean]}
`, upstreamURL)
	if err := os.WriteFile(filepath.Join(root, "settings", "enrichment.yaml"), []byte(settings), 0o600); err != nil {
		t.Fatal(err)
	}
	return root
}

func TestV2CleanInstallWorkflow(t *testing.T) {
	yt := &cleanWorkflowYouTrack{
		issues: make(map[string]map[string]any), comments: make(map[string][]map[string]any),
	}
	upstream := httptest.NewServer(yt)
	t.Cleanup(upstream.Close)
	var metricsQueries atomic.Int32
	grafana := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path != "/api/datasources/proxy/uid/metrics-test/api/v1/query_range" || r.URL.Query().Get("query") != `up{ namespace="test" }` {
			w.WriteHeader(http.StatusNotFound)
			return
		}
		metricsQueries.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = fmt.Fprintf(w, `{"status":"success","data":{"resultType":"matrix","result":[{"metric":{"job":"local"},"values":[[%d,"7"]]}]}}`, time.Now().Unix())
	}))
	t.Cleanup(grafana.Close)
	originalTransport := http.DefaultTransport
	http.DefaultTransport = cleanGrafanaTransport{
		host: grafana.Listener.Addr().String(), local: grafana.Client().Transport, upstream: originalTransport,
	}
	t.Cleanup(func() { http.DefaultTransport = originalTransport })
	server := testnats.Start(t)
	ctx := context.Background()
	cfg := roleTestConfig(t, server.URL(), cleanEnrichmentProcedures(t, grafana.URL))
	cfg.Host.Enable = []string{
		"aggregate", "closure", "link", "ticket", "enrich", "context_alert", "compare_past_period",
		"snapshot_active_alerts", "alerts_query", "ticket_note", "ticket_comment_once", "panel_resolve",
		"panel_render_attach", "query_run_summarize",
	}
	cfg.Host.GrafanaBaseURL = grafana.URL
	cfg.Host.GrafanaDatasources = map[string]string{"vm": "metrics-test", "loki": "logs-test"}
	cfg.NATS.MemberTTL = 120 * 24 * time.Hour
	cfg.Ingress.Sources["youtrack"] = config.SourceConfig{
		AuthKind: "header", AuthHeader: "X-Aegis-Token", Secrets: map[string]string{"workflow": "test-workflow"},
	}
	cfg.Effector = &config.EffectorConfig{Target: "youtrack", YouTrack: &config.YouTrackConfig{
		BaseURL: upstream.URL, Token: ytToken, Projects: []string{"OPS"}, CreateGrace: 10 * time.Second, RepeatMax: 1,
	}}
	cfg.Effectors = make(map[string]*config.EffectorConfig)
	for _, target := range []string{"grafana", "metrics", "logs", "alerts"} {
		cfg.Effectors[target] = &config.EffectorConfig{Target: target, Grafana: &config.GrafanaConfig{
			BaseURL: grafana.URL, Token: "test-grafana", OrgID: 1, Datasources: cfg.Host.GrafanaDatasources,
		}}
	}
	logger := slog.New(slog.DiscardHandler)
	conn, err := openV2Host(ctx, cfg, false, logger)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(conn.Close)
	if err := server.DeleteConsumer("AEGIS", "stage-ingest"); err != nil {
		t.Fatal(err)
	}
	if err := runV2Provision(ctx, cfg, logger); err != nil {
		t.Fatal(err)
	}
	startCleanInstallRole(t, cfg, config.EffectorRole("youtrack"))
	for _, target := range []string{"grafana", "metrics", "logs", "alerts"} {
		startCleanInstallRole(t, cfg, config.EffectorRole(target))
	}
	hostAddress, _ := startCleanInstallRole(t, cfg, config.RoleHost)
	a, stopA := startCleanInstallRole(t, cfg, config.RoleIngress)
	b, _ := startCleanInstallRole(t, cfg, config.RoleIngress)

	post := func(url, path, body string, wantStatus int) bool {
		t.Helper()
		req, err := http.NewRequest(http.MethodPost, url+path, strings.NewReader(body))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		if path == ingress.YouTrackPath {
			req.Header.Set("X-Aegis-Token", "test-workflow")
		}
		client := &http.Client{Timeout: 10 * time.Second}
		resp, err := client.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		if resp.StatusCode != wantStatus {
			answer, _ := io.ReadAll(resp.Body)
			t.Fatalf("POST %s: got %d, want %d: %s", path, resp.StatusCode, wantStatus, answer)
		}
		if wantStatus != http.StatusOK {
			return false
		}
		var answer struct {
			Duplicate bool `json:"duplicate"`
		}
		if err := json.NewDecoder(resp.Body).Decode(&answer); err != nil {
			t.Fatal(err)
		}
		return answer.Duplicate
	}
	waitFor := func(reason string, check func() bool) {
		t.Helper()
		deadline := time.Now().Add(65 * time.Second)
		for time.Now().Before(deadline) {
			if check() {
				return
			}
			time.Sleep(50 * time.Millisecond)
		}
		t.Fatalf("%s; data=%s", reason, dumpCmdStore(conn.Data(), ""))
	}
	waitFor("enrichment process did not register", func() bool {
		response := getEventually(t, hostAddress+"/v1/registry")
		defer response.Body.Close()
		var snapshot registry.Inspection
		if err := json.NewDecoder(response.Body).Decode(&snapshot); err != nil {
			t.Fatal(err)
		}
		blocked, isBlocked := snapshot.Blocked["enrich"]
		if blocked.Reason == "settings_rejected" || blocked.Reason == "target_disabled" {
			t.Fatalf("enrichment settings or dependency rejected: %+v; blocked=%+v", blocked, snapshot.Blocked)
		}
		var consumer struct {
			NumWaiting int `json:"num_waiting"`
		}
		return !isBlocked && snapshot.Targets["metrics.query_range"].State == registry.Available &&
			server.JS("CONSUMER.INFO.AEGIS.proc-enrich", nil, &consumer) == nil && consumer.NumWaiting > 0
	})
	digest := sha256.Sum256([]byte("CleanInstallAlert"))
	hash := fmt.Sprintf("%x", digest)
	linkKey := "link." + hash
	readLink := func() cleanLink {
		t.Helper()
		var link cleanLink
		entry, err := conn.Data().Get(ctx, linkKey)
		if err == nil {
			if err := json.Unmarshal(entry.Value, &link); err != nil {
				t.Fatal(err)
			}
		}
		return link
	}
	countRecords := func() int {
		t.Helper()
		records, err := store.List(ctx, conn.Records(), "record.")
		if err != nil {
			t.Fatal(err)
		}
		return len(records)
	}
	memberEntries := func(prefix string) []store.Entry {
		t.Helper()
		entries, err := store.List(ctx, conn.Data(), prefix)
		if err != nil {
			t.Fatal(err)
		}
		return entries
	}
	checkTicketIndex := func(ticket string) {
		t.Helper()
		entry, err := conn.Data().Get(ctx, "ticket."+ticket)
		if err != nil {
			t.Fatal(err)
		}
		var index struct {
			Link  string   `json:"link"`
			Links []string `json:"links"`
		}
		if err := json.Unmarshal(entry.Value, &index); err != nil || index.Link != linkKey || len(index.Links) != 1 || index.Links[0] != linkKey {
			t.Fatalf("ticket %s index=%+v error=%v", ticket, index, err)
		}
	}
	startsAt := time.Now().UTC().Format(time.RFC3339Nano)
	alert := func(number int) string {
		return fmt.Sprintf(`{"externalURL":"https://alertmanager.example","alerts":[{"status":"firing","labels":{"alertname":"CleanInstallAlert","kubernetes_cluster_name":"local","namespace":"test"},"annotations":{"test_notice":"firing-%d"},"startsAt":%q}]}`, number, startsAt)
	}
	if post(a, ingress.AlertmanagerPath, alert(1), http.StatusOK) {
		t.Fatal("the first firing was marked duplicate")
	}
	if !post(b, ingress.AlertmanagerPath, alert(1), http.StatusOK) {
		t.Fatal("the second replica did not deduplicate the same webhook")
	}
	stopA()
	waitFor("first issue did not attach", func() bool {
		link := readLink()
		return link.State == "open" && link.Ticket == "OPS-1"
	})
	first := readLink()
	yt.mu.Lock()
	created, recovered := yt.creates, yt.recoveredSearch
	yt.mu.Unlock()
	if first.Episode == "" || created != 1 || !recovered || countRecords() != 1 {
		t.Fatalf("first firing: link=%+v creates=%d recovered=%v records=%d", first, created, recovered, countRecords())
	}
	t.Logf("first episode %s recovered the external create", first.Episode)
	waitForEnrichment := func(issue string, wantQueries int32) {
		t.Helper()
		waitFor("enrichment comment did not arrive for "+issue, func() bool {
			yt.mu.Lock()
			defer yt.mu.Unlock()
			for _, comment := range yt.comments[issue] {
				if text := comment["text"].(string); strings.Contains(text, "Local availability") && strings.Contains(text, "yt_slices") {
					return metricsQueries.Load() == wantQueries
				}
			}
			return false
		})
	}
	waitForEnrichment("OPS-1", 1)

	post(b, ingress.AlertmanagerPath, alert(2), http.StatusOK)
	waitFor("repeat comment was not sent", func() bool {
		yt.mu.Lock()
		defer yt.mu.Unlock()
		comments := yt.comments["OPS-1"]
		return len(comments) == 2 && strings.Contains(comments[1]["text"].(string), "yt_repeat") && strings.Contains(comments[1]["text"].(string), "CleanInstallAlert")
	})
	if link := readLink(); link != first {
		t.Fatalf("repeat changed the episode or ticket: %+v -> %+v", first, link)
	}
	changedAt := time.Now().UnixMilli()
	stateBody := func(stamp int64) string {
		return fmt.Sprintf(`{"issue":"OPS-1","resolved":true,"changed_at":%d}`, stamp)
	}
	stream, err := conn.JetStream().Stream(ctx, "AEGIS")
	if err != nil {
		t.Fatal(err)
	}
	for _, invalid := range []string{
		`{"issue":"OPS-1","resolved":true}`,
		fmt.Sprintf(`{"issue":"","resolved":true,"changed_at":%d}`, changedAt),
	} {
		post(b, ingress.YouTrackPath, invalid, http.StatusBadRequest)
		if _, err := stream.GetLastMsgForSubject(ctx, ingress.YouTrackSubject); !errors.Is(err, jetstream.ErrMsgNotFound) {
			t.Fatalf("invalid callback must leave the state subject empty: %v", err)
		}
	}
	yt.mu.Lock()
	yt.issues["OPS-1"]["resolved"] = changedAt
	yt.mu.Unlock()
	post(b, ingress.YouTrackPath, stateBody(changedAt), http.StatusOK)
	waitFor("resolution did not close the original episode", func() bool {
		link := readLink()
		return link.State == "closed" && link.Episode == first.Episode && link.Ticket == first.Ticket
	})
	memberPrefix := "member." + hash + "." + first.Episode + "."
	members := memberEntries(memberPrefix)
	if len(members) != 2 {
		t.Fatalf("closed episode retained %d memberships, want two", len(members))
	}
	dataStream, err := conn.JetStream().Stream(ctx, "KV_aegis")
	if err != nil {
		t.Fatal(err)
	}
	for _, member := range members {
		message, err := dataStream.GetLastMsgForSubject(ctx, "$KV.aegis."+member.Key)
		if err != nil {
			t.Fatal(err)
		}
		if ttl, err := time.ParseDuration(message.Header.Get(jetstream.MsgTTLHeader)); err != nil || ttl != cfg.NATS.MemberTTL {
			t.Fatalf("membership %s TTL=%s error=%v", member.Key, ttl, err)
		}
	}
	if compacted := memberEntries("memberc." + hash + "."); len(compacted) != 0 {
		t.Fatalf("clean install compacted membership: %+v", compacted)
	}
	checkTicketIndex("OPS-1")

	post(b, ingress.AlertmanagerPath, alert(3), http.StatusOK)
	waitFor("new firing did not open a new episode", func() bool {
		link := readLink()
		return link.State == "open" && link.Ticket == "OPS-2" && link.Episode != first.Episode
	})
	newEpisode := readLink()
	waitForEnrichment("OPS-2", 2)
	if !post(b, ingress.YouTrackPath, stateBody(changedAt), http.StatusOK) {
		t.Fatal("same close event was not deduplicated")
	}
	if post(b, ingress.YouTrackPath, stateBody(changedAt-1), http.StatusOK) {
		t.Fatal("older distinct callback was deduplicated before closure")
	}
	var hook struct {
		Message struct {
			Sequence uint64 `json:"seq"`
		} `json:"message"`
	}
	if err := server.JS("STREAM.MSG.GET.AEGIS", map[string]any{"last_by_subj": ingress.YouTrackSubject}, &hook); err != nil {
		t.Fatal(err)
	}
	waitFor("closure did not settle the stale callback", func() bool {
		var consumer struct {
			AckFloor struct {
				Stream uint64 `json:"stream_seq"`
			} `json:"ack_floor"`
		}
		return server.JS("CONSUMER.INFO.AEGIS.proc-closure", nil, &consumer) == nil &&
			hook.Message.Sequence > 0 && consumer.AckFloor.Stream >= hook.Message.Sequence
	})
	if link := readLink(); link != newEpisode {
		t.Fatalf("stale callback changed the new episode: %+v -> %+v", newEpisode, link)
	}
	checkTicketIndex("OPS-1")
	checkTicketIndex("OPS-2")
	yt.mu.Lock()
	created = yt.creates
	comments := len(yt.comments["OPS-1"]) + len(yt.comments["OPS-2"])
	yt.mu.Unlock()
	if created != 2 || comments != 3 || countRecords() != 3 {
		t.Fatalf("final counts: issues=%d comments=%d records=%d", created, comments, countRecords())
	}
	var subjectCounts struct {
		State struct {
			Subjects map[string]uint64 `json:"subjects"`
		} `json:"state"`
	}
	if err := server.JS("STREAM.INFO.AEGIS", map[string]any{"subjects_filter": "aegis.>"}, &subjectCounts); err != nil {
		t.Fatal(err)
	}
	for subject, want := range map[string]uint64{
		"aegis.in.alertmanager.notification": 3, "aegis.alert": 3, ingress.YouTrackSubject: 2,
	} {
		if got := subjectCounts.State.Subjects[subject]; got != want {
			t.Errorf("%s: got %d stored messages, want %d", subject, got, want)
		}
	}
	t.Logf("clean lifecycle passed: episodes %s and %s, 2 issues, 2 enrichment comments, 1 repeat comment, 3 records", first.Episode, newEpisode.Episode)
}
