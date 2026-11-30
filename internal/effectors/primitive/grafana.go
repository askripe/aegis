package primitive

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"image/png"
	"mime"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"
)

var renderVarPattern = regexp.MustCompile(`^[A-Za-z0-9_]{1,64}$`)

// GrafanaService owns the GET-only Grafana operations.
type GrafanaService struct {
	HTTP        *HTTPClient
	OrgID       int
	RenderScale int
	Datasources map[string]string
	// ExtraDatasource resolves an additional datasource alias learned from a
	// template registration (owner answer E-41) for a call without a
	// template: the preflight probe of the metrics and logs effectors (P-158).
	// nil means none: the alerts effector leaves it nil, so alerts.snapshot
	// on an additional alias answers precondition unknown_datasource.
	ExtraDatasource func(alias string) (string, bool)
	// ExtraDatasourceFor resolves an additional datasource alias for a query
	// of one template: the uid of the template's process type and settings
	// revision (owner answer E-71 to F-1061, option b; the current revision's
	// uid, owner answer E-79 to blocker F-1155, P-158); nil falls back to
	// ExtraDatasource.
	ExtraDatasourceFor func(templateID, alias string) (string, bool)
	Blobs              BlobStore
	Gates              *GateSet
	Now                func() time.Time
}

func (g *GrafanaService) now() time.Time {
	if g.Now != nil {
		return g.Now()
	}
	return time.Now()
}

func (g *GrafanaService) get(ctx context.Context, path, route string, query url.Values, cap int64, budget time.Duration) (*HTTPResponse, *Error) {
	if g.HTTP == nil {
		return nil, Failure(ClassTransient, CodeConnect)
	}
	response, failure := g.HTTP.Do(ctx, HTTPRequest{Method: http.MethodGet, Path: path, RouteTemplate: route, Query: query}, cap, budget)
	if failure != nil {
		return nil, failure
	}
	if failure := ClassifyHTTP(response, http.MethodGet, route, g.now()); failure != nil {
		return response, failure
	}
	return response, nil
}

// SearchArgs contains only the supported dashboard-search filters.
type SearchArgs struct {
	Query         string
	Tag           string
	DashboardUIDs []string
	FolderUIDs    []string
	Limit         int
}

type SearchItem struct {
	UID       string   `json:"uid"`
	Title     string   `json:"title"`
	FolderUID string   `json:"folder_uid"`
	Tags      []string `json:"tags"`
}

func (g *GrafanaService) Search(ctx context.Context, args SearchArgs) (map[string]any, *Error) {
	if args.Limit == 0 {
		args.Limit = 100
	}
	if args.Limit < 1 || args.Limit > 100 {
		return nil, Failure(ClassInvalid, CodeBadLimit)
	}
	for _, uid := range append(append([]string{}, args.DashboardUIDs...), args.FolderUIDs...) {
		if !ValidUID(uid) {
			return nil, Failure(ClassInvalid, CodeBadUID)
		}
	}
	query := url.Values{"type": {"dash-db"}, "limit": {strconv.Itoa(args.Limit)}}
	if args.Query != "" {
		query.Set("query", args.Query)
	}
	if args.Tag != "" {
		query.Set("tag", args.Tag)
	}
	for _, uid := range args.DashboardUIDs {
		query.Add("dashboardUIDs", uid)
	}
	for _, uid := range args.FolderUIDs {
		query.Add("folderUIDs", uid)
	}
	response, failure := g.get(ctx, "/api/search", "/api/search", query, GrafanaJSONCap, CallBudget("grafana", "search", false))
	if failure != nil {
		if response != nil && response.Status == http.StatusNotFound {
			return nil, Failure(ClassPrecondition, CodeUnsupportedAPI)
		}
		return nil, failure
	}
	var raw []struct {
		UID       string   `json:"uid"`
		Title     string   `json:"title"`
		FolderUID string   `json:"folderUid"`
		Tags      []string `json:"tags"`
	}
	if failure := DecodeJSON(response.Body, &raw); failure != nil {
		return nil, failure
	}
	items := make([]SearchItem, 0, len(raw))
	for _, item := range raw {
		if item.Tags == nil {
			item.Tags = []string{}
		}
		items = append(items, SearchItem{UID: item.UID, Title: item.Title, FolderUID: item.FolderUID, Tags: item.Tags})
	}
	outcome := "ok"
	if len(items) == 0 {
		outcome = "empty"
	}
	return CapOutput(map[string]any{"outcome": outcome, "items": items}, "items", 100)
}

type DashboardPanel struct {
	ID       int64  `json:"id"`
	Title    string `json:"title"`
	Type     string `json:"type"`
	RowTitle string `json:"row_title,omitempty"`
}

type DashboardVariable struct {
	Name      string `json:"name"`
	Value     any    `json:"value"`
	Options   []any  `json:"options"`
	Truncated bool   `json:"truncated"`
}

func (g *GrafanaService) Dashboard(ctx context.Context, uid string) (map[string]any, *Error) {
	if !ValidUID(uid) {
		return nil, Failure(ClassInvalid, CodeBadUID)
	}
	path := "/api/dashboards/uid/" + uid
	response, failure := g.get(ctx, path, "/api/dashboards/uid/{uid}", nil, GrafanaJSONCap, CallBudget("grafana", "dashboard", false))
	if failure != nil {
		if response != nil && response.Status == http.StatusNotFound {
			return map[string]any{"outcome": "not_found"}, nil
		}
		return nil, failure
	}
	var answer struct {
		Dashboard json.RawMessage `json:"dashboard"`
	}
	if failure := DecodeJSON(response.Body, &answer); failure != nil || len(answer.Dashboard) == 0 {
		return nil, Failure(ClassPrecondition, CodeUnsupportedSchema)
	}
	var dashboard struct {
		UID     string `json:"uid"`
		Version int64  `json:"version"`
		Title   string `json:"title"`
		Spec    any    `json:"spec"`
		Panels  *[]struct {
			ID     int64  `json:"id"`
			Title  string `json:"title"`
			Type   string `json:"type"`
			Panels []struct {
				ID    int64  `json:"id"`
				Title string `json:"title"`
				Type  string `json:"type"`
			} `json:"panels"`
		} `json:"panels"`
		Templating struct {
			List []struct {
				Name    string `json:"name"`
				Current struct {
					Value any `json:"value"`
				} `json:"current"`
				Options []struct {
					Text  any `json:"text"`
					Value any `json:"value"`
				} `json:"options"`
			} `json:"list"`
		} `json:"templating"`
	}
	if err := json.Unmarshal(answer.Dashboard, &dashboard); err != nil || dashboard.Spec != nil || dashboard.Panels == nil {
		return nil, Failure(ClassPrecondition, CodeUnsupportedSchema)
	}
	panels := make([]DashboardPanel, 0)
	panelTruncated := false
	var addPanels func(rows []struct {
		ID     int64  `json:"id"`
		Title  string `json:"title"`
		Type   string `json:"type"`
		Panels []struct {
			ID    int64  `json:"id"`
			Title string `json:"title"`
			Type  string `json:"type"`
		} `json:"panels"`
	}, row string)
	addPanels = func(rows []struct {
		ID     int64  `json:"id"`
		Title  string `json:"title"`
		Type   string `json:"type"`
		Panels []struct {
			ID    int64  `json:"id"`
			Title string `json:"title"`
			Type  string `json:"type"`
		} `json:"panels"`
	}, row string) {
		// An expanded row keeps its panels as the top-level siblings that
		// follow it, so the enclosing row title carries across siblings until
		// the next row; a collapsed row nests them in its own panels (PRIM-8).
		rowTitle := row
		for _, panel := range rows {
			if panel.Type == "row" {
				rowTitle = panel.Title
			}
			if len(panels) < 200 {
				panels = append(panels, DashboardPanel{ID: panel.ID, Title: panel.Title, Type: panel.Type, RowTitle: rowTitle})
			} else {
				panelTruncated = true
			}
			for _, nested := range panel.Panels {
				if len(panels) < 200 {
					panels = append(panels, DashboardPanel{ID: nested.ID, Title: nested.Title, Type: nested.Type, RowTitle: rowTitle})
				} else {
					panelTruncated = true
				}
			}
		}
	}
	addPanels(*dashboard.Panels, "")
	variables := make([]DashboardVariable, 0, len(dashboard.Templating.List))
	for _, variable := range dashboard.Templating.List {
		options := make([]any, 0, min(len(variable.Options), 50))
		for i, option := range variable.Options {
			if i == 50 {
				break
			}
			if option.Value != nil {
				options = append(options, option.Value)
			} else {
				options = append(options, option.Text)
			}
		}
		variables = append(variables, DashboardVariable{Name: variable.Name, Value: variable.Current.Value,
			Options: options, Truncated: len(variable.Options) > 50})
	}
	output := map[string]any{"outcome": "ok", "uid": dashboard.UID, "version": dashboard.Version,
		"title": dashboard.Title, "panels": panels, "variables": variables}
	if panelTruncated {
		output["truncated"] = true
	}
	return CapOutputCollections(output, "panels", 200, "variables")
}

// RenderArgs uses any for panel_id so a JSON string can be rejected with the
// required bad_panel_id rather than a generic decoder failure.
type RenderArgs struct {
	UID     string            `json:"uid"`
	PanelID any               `json:"panel_id"`
	FromMS  int64             `json:"from_ms"`
	ToMS    int64             `json:"to_ms"`
	Vars    map[string]string `json:"vars"`
	Size    string            `json:"size"`
	Theme   string            `json:"theme"`
}

// DecodeRenderArgs applies the closed render schema while retaining panel_id's
// semantic bad_panel_id validation for strings and other non-integer values.
func DecodeRenderArgs(data []byte) (RenderArgs, *Error) {
	var args RenderArgs
	if failure := decodeStrict(data, &args); failure != nil {
		return RenderArgs{}, failure
	}
	return args, nil
}

func positivePanelID(value any) (int, bool) {
	var number int64
	switch value := value.(type) {
	case int:
		if value <= 0 {
			return 0, false
		}
		return value, true
	case int64:
		number = value
	case float64:
		if value != float64(int64(value)) {
			return 0, false
		}
		number = int64(value)
	case json.Number:
		parsed, err := strconv.ParseInt(string(value), 10, 64)
		if err != nil {
			return 0, false
		}
		number = parsed
	default:
		return 0, false
	}
	if number <= 0 || int64(int(number)) != number {
		return 0, false
	}
	return int(number), true
}

var renderSizes = map[string][2]int{"s": {800, 400}, "m": {1000, 500}, "l": {1600, 800}}

// renderSize returns the preset dimensions of a PRIM-9 size. E-25 / F-21
// (amendment P-26): the GRL-29 default size is l and the only accepted values
// are the PRIM-9 presets s, m and l; the wide/tall aliases of the temporary
// answer are removed.
func renderSize(size string) ([2]int, bool) {
	dimensions, ok := renderSizes[size]
	return dimensions, ok
}

func validateRender(args RenderArgs) (int, [2]int, *Error) {
	if !ValidUID(args.UID) {
		return 0, [2]int{}, Failure(ClassInvalid, CodeBadUID)
	}
	panelID, ok := positivePanelID(args.PanelID)
	if !ok {
		return 0, [2]int{}, Failure(ClassInvalid, CodeBadPanelID)
	}
	if args.FromMS < 0 || args.ToMS <= args.FromMS || args.ToMS-31*24*60*60*1000 > args.FromMS {
		return 0, [2]int{}, Failure(ClassInvalid, CodeBadWindow)
	}
	size, ok := renderSize(args.Size)
	if !ok || (args.Theme != "light" && args.Theme != "dark") {
		return 0, [2]int{}, Failure(ClassInvalid, CodeBadArgs)
	}
	for name, value := range args.Vars {
		if !renderVarPattern.MatchString(name) || !utf8.ValidString(value) || len(value) > 256 {
			return 0, [2]int{}, Failure(ClassInvalid, CodeBadVars)
		}
	}
	return panelID, size, nil
}

// RenderObjectName hashes the fully canonical argument set, including scale and
// org ID because both affect the bytes expected from the renderer.
func RenderObjectName(args RenderArgs, scale, orgID int) (string, *Error) {
	panelID, _, failure := validateRender(args)
	if failure != nil {
		return "", failure
	}
	vars := args.Vars
	if vars == nil {
		vars = map[string]string{}
	}
	if scale == 0 {
		scale = 1
	}
	canonical := struct {
		UID     string            `json:"uid"`
		PanelID int               `json:"panel_id"`
		FromMS  int64             `json:"from_ms"`
		ToMS    int64             `json:"to_ms"`
		Vars    map[string]string `json:"vars"`
		Size    string            `json:"size"`
		Theme   string            `json:"theme"`
		Scale   int               `json:"scale"`
		OrgID   int               `json:"org_id"`
	}{args.UID, panelID, args.FromMS, args.ToMS, vars, args.Size, args.Theme, scale, orgID}
	encoded, _ := json.Marshal(canonical)
	digest := sha256.Sum256(encoded)
	return "render/" + hex.EncodeToString(digest[:]) + ".png", nil
}

// RendererUnavailable identifies only renderer-specific configuration answers:
// a 404 of the render route and the renderer's own HTML page answered with 200.
// A 5xx is a check failure, not a configuration state, and gates nothing
// (PRIM-20); the render's own call classifies it.
func RendererUnavailable(response *HTTPResponse) bool {
	if response == nil {
		return false
	}
	if response.Status == http.StatusNotFound {
		return true
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if response.Status == http.StatusOK && mediaType == "text/html" {
		body := strings.ToLower(string(response.Body))
		return strings.Contains(body, "renderer") && (strings.Contains(body, "unavailable") || strings.Contains(body, "not found") || strings.Contains(body, "not enabled"))
	}
	return false
}

func (g *GrafanaService) Render(ctx context.Context, args RenderArgs) (map[string]any, *Error) {
	panelID, dimensions, failure := validateRender(args)
	if failure != nil {
		return nil, failure
	}
	if g.Gates != nil {
		if failure := g.Gates.Check("grafana.render_panel"); failure != nil {
			return nil, failure
		}
	}
	scale := g.RenderScale
	if scale == 0 {
		scale = 1
	}
	name, failure := RenderObjectName(args, scale, g.OrgID)
	if failure != nil {
		return nil, failure
	}
	width, height := dimensions[0]*scale, dimensions[1]*scale
	if g.Blobs == nil {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	object, err := g.Blobs.Get(ctx, BlobBucket, name)
	if err == nil {
		actual := MakeBlobRef(BlobBucket, name, object.Ref.ContentType, object.Data)
		if object.Ref.ContentType != "image/png" || object.Ref.SHA256 != actual.SHA256 || object.Ref.Size != actual.Size {
			return nil, Failure(ClassInvalid, CodeBadBlob)
		}
		config, decodeErr := png.DecodeConfig(bytes.NewReader(object.Data))
		if decodeErr != nil || config.Width != width || config.Height != height {
			return nil, Failure(ClassInvalid, CodeBadBlob)
		}
		return map[string]any{"outcome": "ok", "blob": object.Ref, "width": width, "height": height}, nil
	}
	if !errors.Is(err, ErrObjectNotFound) {
		return nil, Failure(ClassTransient, CodeConnect)
	}
	query := url.Values{"orgId": {strconv.Itoa(g.OrgID)}, "panelId": {strconv.Itoa(panelID)},
		"from": {strconv.FormatInt(args.FromMS, 10)}, "to": {strconv.FormatInt(args.ToMS, 10)},
		"width": {strconv.Itoa(width)}, "height": {strconv.Itoa(height)}, "tz": {"UTC"},
		"theme": {args.Theme}, "timeout": {"20"}}
	for name, value := range args.Vars {
		query.Set("var-"+name, value)
	}
	path := "/render/d-solo/" + args.UID + "/_"
	response, failure := g.get(ctx, path, "/render/d-solo/{uid}/_", query, PNGCap, CallBudget("grafana", "render_panel", false))
	if failure != nil {
		if RendererUnavailable(response) {
			return nil, Failure(ClassPrecondition, CodeRendererUnavailable)
		}
		return nil, failure
	}
	if response.Status != http.StatusOK {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	// The renderer-unavailable page arrives with status 200 (PRIM-9).
	if RendererUnavailable(response) {
		return nil, Failure(ClassPrecondition, CodeRendererUnavailable)
	}
	mediaType, _, _ := mime.ParseMediaType(response.Header.Get("Content-Type"))
	if mediaType != "image/png" || !bytes.HasPrefix(response.Body, []byte("\x89PNG\r\n\x1a\n")) {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	config, decodeErr := png.DecodeConfig(bytes.NewReader(response.Body))
	if decodeErr != nil || config.Width != width || config.Height != height {
		return nil, Failure(ClassTransient, CodeBadAnswer)
	}
	reference, putErr := g.Blobs.Put(ctx, BlobBucket, name, "image/png", response.Body)
	if putErr != nil {
		return nil, Failure(ClassTransient, CodeConnect)
	}
	return map[string]any{"outcome": "ok", "blob": reference, "width": width, "height": height}, nil
}

// Health is the ungated startup/periodic health probe.
func (g *GrafanaService) Health(ctx context.Context) *Error {
	_, failure := g.get(ctx, "/api/health", "/api/health", nil, GrafanaJSONCap, CallBudget("grafana", "health", false))
	return failure
}

func (g *GrafanaService) datasource(alias string) (string, *Error) {
	return g.datasourceFor("", alias)
}

// datasourceFor resolves the alias of a query of the template templateID; an
// empty templateID is a call without a template.
func (g *GrafanaService) datasourceFor(templateID, alias string) (string, *Error) {
	uid, ok := g.Datasources[alias]
	if !ok && templateID != "" && g.ExtraDatasourceFor != nil {
		uid, ok = g.ExtraDatasourceFor(templateID, alias)
	} else if !ok && g.ExtraDatasource != nil {
		uid, ok = g.ExtraDatasource(alias)
	}
	if !ok {
		return "", Failure(ClassPrecondition, CodeUnknownDatasource)
	}
	if !ValidUID(uid) {
		return "", Failure(ClassPrecondition, CodeUnknownDatasource)
	}
	if g.Gates != nil {
		if failure := g.Gates.CheckDatasource(alias); failure != nil {
			return "", failure
		}
	}
	return uid, nil
}

func proxyPath(uid, route string) string {
	return fmt.Sprintf("/api/datasources/proxy/uid/%s/%s", uid, route)
}
