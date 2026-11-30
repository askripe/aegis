package variables

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/askripe/aegis/internal/effectors/primitive"
)

// Grafana is the read-only access the live check needs: the base URL, the
// bearer token and the uid of every configured datasource alias.
type Grafana struct {
	BaseURL     string
	Token       string
	User        string
	Password    string
	OrgID       int
	Datasources map[string]string
	Client      *http.Client
}

// Result is one entry of the check: a dashboard, a panel or an Explore query.
// Checked is true when the entry was examined before the deadline; OK is true when Grafana answered
// with the expected content; otherwise Error holds what Grafana answered (E-40:
// at worst an error text). An entry reached after the command deadline is not
// checked: Checked and OK are false and Error is NotCheckedDeadline (D-211).
type Result struct {
	Module  string `json:"module"`
	Kind    string `json:"kind"`
	Name    string `json:"name"`
	OK      bool   `json:"ok"`
	Checked bool   `json:"checked"`
	Error   string `json:"error,omitempty"`
}

// NotCheckedDeadline is the error of an entry the check did not reach before
// the command deadline (D-211).
const NotCheckedDeadline = "not checked: deadline"

// callBound gives every Grafana request of the check the effector's call
// bound (PRIM-13, primitive.CallBudget) of the operation the request mirrors
// (owner answer E-71 to F-1153, option a): a dashboard read is
// grafana.dashboard (10 s), a panel render grafana.render_panel (25 s), a
// Prometheus Explore query metrics.query (10 s) and a Loki Explore query
// logs.query_range (15 s). It is a variable only so tests can scale it.
var callBound = primitive.CallBudget

func dashboardBound() time.Duration { return callBound("grafana", "dashboard", false) }

func renderBound() time.Duration { return callBound("grafana", "render_panel", false) }

// exploreBound is the bound of an Explore query on a datasource of the given
// type: a Loki datasource mirrors logs.query_range, any other metrics.query.
func exploreBound(datasourceType string) time.Duration {
	if datasourceType == "loki" {
		return callBound("logs", "query_range", false)
	}
	return callBound("metrics", "query", false)
}

// Check asks Grafana about every dashboard (title and path against
// /api/dashboards/uid), every panel (a render of the panel image) and every
// Explore query (a read-only datasource proxy query with the module's scope as
// the matcher values) of the given modules. It never writes to Grafana.
func Check(ctx context.Context, g Grafana, modules map[string]map[string]any) []Result {
	client := g.Client
	if client == nil {
		client = &http.Client{}
	}
	// A live check never follows a redirect, including one to another origin.
	clientCopy := *client
	clientCopy.CheckRedirect = func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }
	client = &clientCopy
	org := g.OrgID
	if org == 0 {
		org = 1
	}
	var results []Result
	for _, module := range sortedModuleNames(modules) {
		values := modules[module]
		dashboards, _ := section(values, "dashboards")
		for _, name := range sortedKeys(dashboards) {
			dashboard, _ := dashboards[name].(map[string]any)
			uid := nonEmpty(dashboard["uid"])
			result := Result{Module: module, Kind: "dashboard", Name: name}
			panels, _ := section(dashboard, "panels")
			if ctx.Err() != nil {
				results = append(results, notChecked(result))
				for _, panelName := range sortedKeys(panels) {
					results = append(results, notChecked(Result{Module: module, Kind: "panel", Name: name + "." + panelName}))
				}
				continue
			}
			result.Checked = true
			body, status, err := get(ctx, dashboardBound(), client, g, "/api/dashboards/uid/"+url.PathEscape(uid))
			var answer struct {
				Dashboard struct {
					Title string `json:"title"`
				} `json:"dashboard"`
				Meta struct {
					FolderTitle string `json:"folderTitle"`
				} `json:"meta"`
			}
			switch {
			case err != nil:
				result.Error = err.Error()
			case status != http.StatusOK:
				result.Error = fmt.Sprintf("HTTP %d: %s", status, short(body))
			case json.Unmarshal(body, &answer) != nil:
				result.Error = "dashboard answer is not JSON"
			default:
				wantTitle, wantPath := nonEmpty(dashboard["title"]), nonEmpty(dashboard["path"])
				gotPath := answer.Dashboard.Title
				if answer.Meta.FolderTitle != "" && answer.Meta.FolderTitle != "General" {
					gotPath = answer.Meta.FolderTitle + "/" + answer.Dashboard.Title
				}
				if answer.Dashboard.Title != wantTitle || !strings.HasSuffix(wantPath, gotPath) {
					result.Error = fmt.Sprintf("Grafana has title %q path %q, the module says title %q path %q", answer.Dashboard.Title, gotPath, wantTitle, wantPath)
				} else {
					result.OK = true
				}
			}
			results = append(results, result)
			query := url.Values{"orgId": {strconv.Itoa(org)}, "from": {"now-1h"}, "to": {"now"}, "width": {"1000"}, "height": {"500"}, "tz": {"UTC"}}
			vars, _ := section(dashboard, "vars")
			for _, variable := range sortedKeys(vars) {
				if text, ok := vars[variable].(string); ok {
					query.Add("var-"+variable, text)
				} else if list, ok := stringList(vars[variable]); ok {
					for _, item := range list {
						query.Add("var-"+variable, item)
					}
				}
			}
			for _, panelName := range sortedKeys(panels) {
				panel, _ := panels[panelName].(map[string]any)
				id, _ := intValue(panel["panel_id"])
				q := url.Values{}
				for key, list := range query {
					q[key] = append([]string(nil), list...)
				}
				q.Set("panelId", strconv.FormatInt(id, 10))
				r := Result{Module: module, Kind: "panel", Name: name + "." + panelName}
				if ctx.Err() != nil {
					results = append(results, notChecked(r))
					continue
				}
				r.Checked = true
				body, status, err := getRaw(ctx, renderBound(), client, g, "/render/d-solo/"+url.PathEscape(uid)+"/_?"+q.Encode())
				switch {
				case err != nil:
					r.Error = err.Error()
				case status != http.StatusOK || !bytes.HasPrefix(body, []byte("\x89PNG")):
					r.Error = fmt.Sprintf("HTTP %d: %s", status, short(body))
				default:
					r.OK = true
				}
				results = append(results, r)
			}
		}
		explore, _ := section(values, "explore")
		scope, _ := section(values, "scope")
		datasources, _ := section(values, "datasources")
		for _, name := range sortedKeys(explore) {
			entry, _ := explore[name].(map[string]any)
			r := Result{Module: module, Kind: "explore", Name: name}
			if ctx.Err() != nil {
				results = append(results, notChecked(r))
				continue
			}
			r.Checked = true
			alias := nonEmpty(entry["datasource"])
			if target, ok := datasources[alias].(string); ok {
				alias = target
			}
			uid := g.Datasources[alias]
			if additional, ok := datasources[alias].(map[string]any); ok && uid == "" {
				uid = nonEmpty(additional["uid"])
			}
			matchers, _ := stringList(entry["matchers"])
			expr, missing := expand(nonEmpty(entry["template"]), matchers, scope)
			switch {
			case uid == "":
				r.Error = fmt.Sprintf("datasource alias %q is not configured", alias)
			case missing != "":
				r.Error = fmt.Sprintf("scope has no value for matcher %s", missing)
			default:
				now := time.Now()
				params := url.Values{"query": {expr}}
				route := "api/v1/query"
				definition, _ := datasources[alias].(map[string]any)
				if nonEmpty(definition["type"]) == "loki" {
					route = "loki/api/v1/query_range"
					params.Set("start", strconv.FormatInt(now.Add(-5*time.Minute).UnixNano(), 10))
					params.Set("end", strconv.FormatInt(now.UnixNano(), 10))
					params.Set("limit", "1")
				} else {
					params.Set("time", strconv.FormatInt(now.Unix(), 10))
				}
				path := "/api/datasources/proxy/uid/" + url.PathEscape(uid) + "/" + route
				body, status, err := getRaw(ctx, exploreBound(nonEmpty(definition["type"])), client, g, path+"?"+params.Encode())
				var answer struct {
					Status string `json:"status"`
					Error  string `json:"error"`
				}
				switch {
				case err != nil:
					r.Error = err.Error()
				case status != http.StatusOK:
					r.Error = fmt.Sprintf("HTTP %d: %s", status, short(body))
				case json.Unmarshal(body, &answer) != nil:
					r.Error = "query answer is not JSON"
				case answer.Error != "":
					r.Error = answer.Error
				case answer.Status != "success":
					r.Error = "query answer does not have success status"
				default:
					r.OK = true
				}
			}
			results = append(results, r)
		}
	}
	return results
}

// expand substitutes {{selector}} and {{value:<label>}} from the module scope
// the way the effector substitutes alert labels (PRIM-24).
func expand(template string, matchers []string, scope map[string]any) (string, string) {
	parts := make([]string, 0, len(matchers))
	for _, name := range matchers {
		value := nonEmpty(scope[name])
		if value == "" {
			return "", name
		}
		quoted, _ := json.Marshal(value)
		parts = append(parts, name+"="+string(quoted))
		template = strings.ReplaceAll(template, "{{value:"+name+"}}", value)
	}
	return strings.ReplaceAll(template, "{{selector}}", strings.Join(parts, ",")), ""
}

func sortedModuleNames(modules map[string]map[string]any) []string {
	keys := make([]string, 0, len(modules))
	for key := range modules {
		keys = append(keys, key)
	}
	return sortedKeysOf(keys)
}

func sortedKeysOf(keys []string) []string {
	m := make(map[string]any, len(keys))
	for _, key := range keys {
		m[key] = nil
	}
	return sortedKeys(m)
}

// notChecked marks an entry the check did not reach before the command
// deadline (D-211): it is neither a success nor a Grafana failure.
func notChecked(r Result) Result {
	r.OK, r.Checked, r.Error = false, false, NotCheckedDeadline
	return r
}

func get(ctx context.Context, bound time.Duration, client *http.Client, g Grafana, path string) ([]byte, int, error) {
	return do(ctx, bound, client, g, http.MethodGet, path, nil)
}

func getRaw(ctx context.Context, bound time.Duration, client *http.Client, g Grafana, pathAndQuery string) ([]byte, int, error) {
	return do(ctx, bound, client, g, http.MethodGet, pathAndQuery, nil)
}

// do issues one request under its own bound inside the command context.
func do(ctx context.Context, bound time.Duration, client *http.Client, g Grafana, method, path string, body []byte) ([]byte, int, error) {
	ctx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(body)
	}
	request, err := http.NewRequestWithContext(ctx, method, strings.TrimRight(g.BaseURL, "/")+path, reader)
	if err != nil {
		return nil, 0, err
	}
	if g.Token == "" && g.User != "" {
		request.SetBasicAuth(g.User, g.Password)
	}
	if g.Token != "" {
		request.Header.Set("Authorization", "Bearer "+g.Token)
	}
	if body != nil {
		request.Header.Set("Content-Type", "application/json")
	}
	response, err := client.Do(request)
	if err != nil {
		return nil, 0, err
	}
	defer response.Body.Close()
	data, err := io.ReadAll(io.LimitReader(response.Body, 4<<20))
	return data, response.StatusCode, err
}

func short(body []byte) string {
	text := strings.TrimSpace(string(body))
	if len(text) > 300 {
		text = text[:300]
	}
	return text
}
