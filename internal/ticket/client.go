// Package ticket implements the bounded, secret-safe YouTrack HTTP adapter
// used by procedure ticketing and poll-before-comment flows.
// See openspec/specs/ticketing/design.md, "YouTrack adapter".
package ticket

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"
)

// requestTimeout bounds each YouTrack API request.
// See openspec/specs/procedure-runtime/spec.md, PRC-16.
const requestTimeout = 10 * time.Second

// client is the package-local YouTrack boundary: project resolution, issue
// creation, comment creation, and resolved-state polling. NewClient provides
// the HTTP implementation; package tests can provide a fake.
// See openspec/specs/ticketing/spec.md, YT-16 and RV-17.
// See openspec/specs/procedure-runtime/spec.md, PRC-15.
type client interface {
	// resolve returns the internal id of the project with the short name.
	resolve(ctx context.Context, shortName string) (string, error)
	// create creates an issue in the project of the internal id, with the
	// summary and description, and returns its readable issue id.
	create(ctx context.Context, project, summary, description string) (string, error)
	// comment adds one text comment to an issue identified by its readable id.
	comment(ctx context.Context, issue, text string) error
	// poll reports whether an issue identified by its readable id is resolved.
	poll(ctx context.Context, issue string) (bool, error)
}

// These bounds define plausible YouTrack resolved timestamps: 2000-01-01 UTC
// inclusive through 2100-01-01 UTC exclusive.
// See openspec/specs/ticketing/spec.md, RV-17.
const (
	resolvedMin = 946684800000
	resolvedMax = 4102444800000
)

// httpClient uses youtrack.base_url and sends YOUTRACK_TOKEN as a Bearer token
// on each bounded request. Construction performs no request or URL validation;
// configuration owns form validation, while authentication and reachability
// errors surface when a procedure performs ticket work.
// See openspec/specs/ticketing/spec.md, YT-12 and YT-18.
type httpClient struct {
	base  string
	token string
	hc    *http.Client
}

// NewClient returns a YouTrack client using the configured base URL and token.
// The token never reaches logs or errors. Redirects are not followed, so a 3xx
// response reaches do unchanged and is treated as an error response.
// See openspec/specs/ticketing/spec.md, YT-18.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
// It returns the unexported client on purpose: code outside the package
// passes the result straight to Export (as the core does) and so only ever
// holds the exported *YouTrack.
func NewClient(baseURL, token string) client {
	hc := &http.Client{
		Timeout: requestTimeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
	return &httpClient{base: baseURL, token: token, hc: hc}
}

// resolveRequest builds the project-resolution method and path: the short name
// is path-escaped and the response requests the internal id.
// See openspec/specs/ticketing/design.md, "YouTrack adapter".
func resolveRequest(shortName string) (method, path string) {
	return http.MethodGet, "/api/admin/projects/" + url.PathEscape(shortName) + "?fields=id"
}

// createRequest returns the issue-creation method and path requesting idReadable.
func createRequest() (method, path string) {
	return http.MethodPost, "/api/issues?fields=idReadable"
}

// commentRequest returns the method and escaped path for adding an issue comment.
func commentRequest(issue string) (method, path string) {
	return http.MethodPost, "/api/issues/" + url.PathEscape(issue) + "/comments"
}

// pollRequest returns the method and escaped path requesting an issue's resolved field.
// See openspec/specs/ticketing/spec.md, RV-17.
func pollRequest(issue string) (method, path string) {
	return http.MethodGet, "/api/issues/" + url.PathEscape(issue) + "?fields=resolved"
}

func (c *httpClient) poll(ctx context.Context, issue string) (bool, error) {
	method, path := pollRequest(issue)
	var out json.RawMessage
	if err := c.do(ctx, method, path, nil, &out); err != nil {
		return false, err
	}
	resolved, err := pollResolved(out)
	if err != nil {
		return false, fmt.Errorf("ticket: %s %s: %w", method, path, err)
	}
	return resolved, nil
}

// pollResolved reads the resolved field of a successful poll response. A JSON
// number inside the plausible epoch-ms range is resolved, null is not
// resolved, and every other form — not JSON, not an object, the field absent,
// another JSON kind or a number outside the range — carries no readable state.
// See openspec/specs/ticketing/spec.md, RV-17.
func pollResolved(body []byte) (bool, error) {
	var top map[string]json.RawMessage
	if err := json.Unmarshal(body, &top); err != nil || top == nil {
		return false, errors.New("poll answer is not a JSON object")
	}
	raw, ok := top["resolved"]
	if !ok {
		return false, errors.New("poll answer has no resolved field")
	}
	raw = bytes.TrimSpace(raw)
	if bytes.Equal(raw, []byte("null")) {
		return false, nil
	}
	if len(raw) == 0 || (raw[0] != '-' && (raw[0] < '0' || raw[0] > '9')) {
		return false, errors.New("poll answer resolved is neither a number nor null")
	}
	n, err := strconv.ParseFloat(string(raw), 64)
	if err != nil {
		return false, errors.New("poll answer resolved is not a number")
	}
	if n < resolvedMin || n >= resolvedMax {
		return false, errors.New("poll answer resolved is outside the epoch-ms range")
	}
	return true, nil
}

func (c *httpClient) resolve(ctx context.Context, shortName string) (string, error) {
	method, path := resolveRequest(shortName)
	var out struct {
		ID string `json:"id"`
	}
	if err := c.do(ctx, method, path, nil, &out); err != nil {
		return "", err
	}
	if out.ID == "" {
		return "", fmt.Errorf("ticket: %s %s: answer carries no project id", method, path)
	}
	return out.ID, nil
}

func (c *httpClient) create(ctx context.Context, projectID, summary, description string) (string, error) {
	// The YouTrack request body nests the internal project id with summary and description.
	body := struct {
		Project struct {
			ID string `json:"id"`
		} `json:"project"`
		Summary     string `json:"summary"`
		Description string `json:"description"`
	}{Summary: summary, Description: description}
	body.Project.ID = projectID
	method, path := createRequest()
	var out map[string]json.RawMessage
	if err := c.do(ctx, method, path, body, &out); err != nil {
		return "", err
	}
	id, err := readableID(out)
	if err != nil {
		return "", fmt.Errorf("ticket: %s %s: %w", method, path, err)
	}
	return id, nil
}

func (c *httpClient) comment(ctx context.Context, issue, text string) error {
	body := struct {
		Text string `json:"text"`
	}{Text: text}
	method, path := commentRequest(issue)
	return c.do(ctx, method, path, body, nil)
}

// do appends the API path to the configured base URL without normalization,
// sends the Bearer token, and decodes a 2xx response into out. A non-2xx
// response is an error, and errors expose no token, request body, or response body.
// See openspec/specs/ticketing/spec.md, YT-12 and YT-18.
// See openspec/specs/process-lifecycle/spec.md, IF-20.
func (c *httpClient) do(ctx context.Context, method, path string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return fmt.Errorf("ticket: %s %s: encode request: %w", method, path, err)
		}
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base+path, rd)
	if err != nil {
		return fmt.Errorf("ticket: %s %s: %w", method, path, err)
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	resp, err := c.hc.Do(req)
	if err != nil {
		return fmt.Errorf("ticket: %s %s: %w", method, path, err)
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode > 299 {
		return statusError(method, path, resp.StatusCode)
	}
	if out != nil {
		// Require exactly one JSON value; unlike a streaming decoder, Unmarshal
		// rejects trailing data.
		// See openspec/specs/ticketing/spec.md, RV-17 and RV-20.
		raw, err := io.ReadAll(resp.Body)
		if err != nil {
			return fmt.Errorf("ticket: %s %s: read answer: %w", method, path, err)
		}
		if err := json.Unmarshal(raw, out); err != nil {
			return fmt.Errorf("ticket: %s %s: decode answer: %w", method, path, err)
		}
	}
	return nil
}

// statusError names only the method, path, and non-2xx status.
// See openspec/specs/ticketing/spec.md, YT-12.
func statusError(method, path string, status int) error {
	return fmt.Errorf("ticket: %s %s: HTTP %d", method, path, status)
}

// readableID returns a non-empty string idReadable; absent, non-string, null,
// or empty values are failures.
// See openspec/specs/ticketing/spec.md, YT-12.
func readableID(out map[string]json.RawMessage) (string, error) {
	id, ok := stringField(out["idReadable"])
	if !ok || id == "" {
		return "", errors.New("answer carries no readable issue id")
	}
	return id, nil
}

// bodyProjectID returns a non-empty internal project id from a resolution response.
// See openspec/specs/ticketing/spec.md, YT-16.
func bodyProjectID(body []byte) (string, error) {
	var out struct {
		ID string `json:"id"`
	}
	if err := json.Unmarshal(body, &out); err != nil {
		return "", fmt.Errorf("answer is not JSON: %w", err)
	}
	if out.ID == "" {
		return "", errors.New("answer carries no project id")
	}
	return out.ID, nil
}

// YouTrack adapts the package-local client to runner.YouTrack without changing
// requests, errors, or timeouts.
// See openspec/specs/procedure-runtime/spec.md, PRC-15.
type YouTrack struct{ c client }

// Export returns the adapter over c. The parameter type is unexported on
// purpose: outside this package c can only be the result of NewClient (the
// core's use); the fake clients that implement client exist only in this
// package's tests. Packages that need a fake YouTrack implement
// runner.YouTrack themselves instead of going through Export.
func Export(c client) *YouTrack { return &YouTrack{c: c} }

// Resolve returns the internal id of the project with the short name.
func (y *YouTrack) Resolve(ctx context.Context, shortName string) (string, error) {
	return y.c.resolve(ctx, shortName)
}

// Create creates an issue and returns its readable id.
func (y *YouTrack) Create(ctx context.Context, projectID, summary, description string) (string, error) {
	return y.c.create(ctx, projectID, summary, description)
}

// Comment adds one comment to the issue.
func (y *YouTrack) Comment(ctx context.Context, issue, text string) error {
	return y.c.comment(ctx, issue, text)
}

// Poll reports whether the issue is resolved.
// See openspec/specs/ticketing/spec.md, RV-17.
func (y *YouTrack) Poll(ctx context.Context, issue string) (bool, error) {
	return y.c.poll(ctx, issue)
}

// stringField returns the string held by raw; JSON null and non-strings fail.
func stringField(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 || bytes.Equal(bytes.TrimSpace(raw), []byte("null")) {
		return "", false
	}
	var s string
	if err := json.Unmarshal(raw, &s); err != nil {
		return "", false
	}
	return s, true
}
