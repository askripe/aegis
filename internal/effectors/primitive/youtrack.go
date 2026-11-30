package primitive

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"mime/multipart"
	"net/http"
	"net/url"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"
)

var (
	issuePattern   = regexp.MustCompile(`^[A-Z][A-Z0-9_]*-[0-9]{1,9}$`)
	projectPattern = regexp.MustCompile(`^[A-Z][A-Z0-9_]{0,19}$`)
)

func ValidIssue(issue string) bool     { return issuePattern.MatchString(issue) }
func ValidProject(project string) bool { return projectPattern.MatchString(project) }

// YouTrackClient owns only YouTrack HTTP routes and credential use.
type YouTrackClient struct {
	HTTP *HTTPClient
	// CallBound returns the bound of one call of a YouTrack call kind; nil
	// selects YouTrackCallBound. The YouTrack effector installs the table it
	// checked at start (YTE-12), so calls and check use one table.
	CallBound func(kind string) time.Duration

	identityMu sync.Mutex
	ownLogin   string
}

func NewYouTrackClient(httpClient *HTTPClient) *YouTrackClient {
	return &YouTrackClient{HTTP: httpClient}
}

func (c *YouTrackClient) callBound(kind string) time.Duration {
	if c.CallBound != nil {
		return c.CallBound(kind)
	}
	return YouTrackCallBound(kind)
}

// SetOwnLogin installs an already observed identity; an empty value clears it.
func (c *YouTrackClient) SetOwnLogin(login string) {
	c.identityMu.Lock()
	c.ownLogin = login
	c.identityMu.Unlock()
}

func (c *YouTrackClient) OwnLogin(ctx context.Context) (string, *Error) {
	c.identityMu.Lock()
	defer c.identityMu.Unlock()
	if c.ownLogin != "" {
		return c.ownLogin, nil
	}
	if c.HTTP == nil {
		return "", Failure(ClassTransient, CodeOwnUserUnknown)
	}
	response, failure := c.HTTP.Do(ctx, HTTPRequest{Method: http.MethodGet, Path: "/api/users/me",
		RouteTemplate: "/api/users/me", Query: url.Values{"fields": {"login"}}}, YouTrackPageCap, c.callBound(YouTrackReadCall))
	if failure != nil {
		if failure.Class == ClassUnauthorized {
			return "", failure
		}
		return "", Failure(ClassTransient, CodeOwnUserUnknown)
	}
	if failure := ClassifyHTTP(response, http.MethodGet, "/api/users/me", time.Now()); failure != nil {
		if failure.Class == ClassUnauthorized {
			return "", failure
		}
		return "", Failure(ClassTransient, CodeOwnUserUnknown)
	}
	var answer struct {
		Login string `json:"login"`
	}
	if failure := DecodeJSON(response.Body, &answer); failure != nil || answer.Login == "" {
		return "", Failure(ClassTransient, CodeOwnUserUnknown)
	}
	c.ownLogin = answer.Login
	return answer.Login, nil
}

type Attachment struct {
	ID       string `json:"id"`
	Name     string `json:"name"`
	Size     int64  `json:"size"`
	MIMEType string `json:"mime_type"`
	Removed  bool   `json:"removed"`
	Author   string `json:"author"`
	Own      bool   `json:"own"`
}

type AttachmentList struct {
	Outcome   string       `json:"outcome"`
	Items     []Attachment `json:"items"`
	Truncated bool         `json:"truncated"`
}

type Comment struct {
	ID         string `json:"id"`
	Created    int64  `json:"created"`
	Deleted    bool   `json:"deleted"`
	Author     string `json:"author"`
	Own        bool   `json:"own"`
	Marker     string `json:"marker,omitempty"`
	MarkerKind string `json:"marker_kind,omitempty"`
}

type CommentList struct {
	Outcome   string    `json:"outcome"`
	Items     []Comment `json:"items"`
	Truncated bool      `json:"truncated"`
}

type rawAuthor struct {
	Login string `json:"login"`
}

func listOutcome(count int) string {
	if count == 0 {
		return "empty"
	}
	return "ok"
}

// YouTrackListPageSize and YouTrackListPages are the PRIM-14 paging numbers of
// a YouTrack list ($top=100, at most ten pages). The custom-field read of the
// create gate and the link-type read of link_issues page with them too (owner
// answer E-70 to blocker F-1039, option (a) of D-202, P-140, F-1040).
const (
	YouTrackListPageSize = 100
	YouTrackListPages    = 10
)

func (c *YouTrackClient) listPage(ctx context.Context, path, route, fields string, skip int) (*HTTPResponse, *Error) {
	if skip > 0 {
		if failure := AcquirePage(ctx); failure != nil {
			return nil, failure
		}
	}
	query := url.Values{"fields": {fields}, "$top": {"100"}, "$skip": {fmt.Sprintf("%d", skip)}}
	response, failure := c.HTTP.Do(ctx, HTTPRequest{Method: http.MethodGet, Path: path, RouteTemplate: route, Query: query}, YouTrackPageCap, c.callBound(YouTrackReadCall))
	if failure != nil {
		return nil, failure
	}
	if response.Status != http.StatusNotFound {
		if failure := ClassifyHTTP(response, http.MethodGet, route, time.Now()); failure != nil {
			return response, failure
		}
	}
	return response, nil
}

func (c *YouTrackClient) ListAttachments(ctx context.Context, issue string) (AttachmentList, *Error) {
	if !ValidIssue(issue) {
		return AttachmentList{}, Failure(ClassInvalid, CodeBadArgs)
	}
	login, failure := c.OwnLogin(ctx)
	if failure != nil {
		return AttachmentList{}, failure
	}
	items := make([]Attachment, 0)
	for page := 0; page < 10; page++ {
		path := "/api/issues/" + issue + "/attachments"
		response, failure := c.listPage(ctx, path, "/api/issues/{issue}/attachments", "id,name,size,mimeType,removed,author(login)", page*100)
		if failure != nil {
			return AttachmentList{}, failure
		}
		if response.Status == http.StatusNotFound {
			return AttachmentList{Outcome: "not_found", Items: []Attachment{}}, nil
		}
		var raw []struct {
			ID       string    `json:"id"`
			Name     string    `json:"name"`
			Size     int64     `json:"size"`
			MIMEType string    `json:"mimeType"`
			Removed  bool      `json:"removed"`
			Author   rawAuthor `json:"author"`
		}
		if failure := DecodeJSON(response.Body, &raw); failure != nil {
			return AttachmentList{}, failure
		}
		for _, item := range raw {
			items = append(items, Attachment{ID: item.ID, Name: item.Name, Size: item.Size, MIMEType: item.MIMEType,
				Removed: item.Removed, Author: item.Author.Login, Own: item.Author.Login != "" && item.Author.Login == login})
		}
		if len(raw) < 100 {
			return AttachmentList{Outcome: listOutcome(len(items)), Items: items}, nil
		}
	}
	return AttachmentList{Outcome: "ok", Items: items, Truncated: true}, nil
}

func (c *YouTrackClient) ListComments(ctx context.Context, issue string) (CommentList, *Error) {
	if !ValidIssue(issue) {
		return CommentList{}, Failure(ClassInvalid, CodeBadArgs)
	}
	login, failure := c.OwnLogin(ctx)
	if failure != nil {
		return CommentList{}, failure
	}
	items := make([]Comment, 0)
	for page := 0; page < 10; page++ {
		path := "/api/issues/" + issue + "/comments"
		response, failure := c.listPage(ctx, path, "/api/issues/{issue}/comments", "id,text,created,deleted,author(login)", page*100)
		if failure != nil {
			return CommentList{}, failure
		}
		if response.Status == http.StatusNotFound {
			return CommentList{Outcome: "not_found", Items: []Comment{}}, nil
		}
		var raw []struct {
			ID      string    `json:"id"`
			Text    string    `json:"text"`
			Created int64     `json:"created"`
			Deleted bool      `json:"deleted"`
			Author  rawAuthor `json:"author"`
		}
		if failure := DecodeJSON(response.Body, &raw); failure != nil {
			return CommentList{}, failure
		}
		for _, item := range raw {
			kind, marker, validMarker := FinalCommentMarker(item.Text)
			authorOwn := item.Author.Login != "" && item.Author.Login == login
			items = append(items, Comment{ID: item.ID, Created: item.Created, Deleted: item.Deleted,
				Author: item.Author.Login, Own: authorOwn && validMarker, Marker: marker, MarkerKind: kind})
		}
		if len(raw) < 100 {
			return CommentList{Outcome: listOutcome(len(items)), Items: items}, nil
		}
	}
	return CommentList{Outcome: "ok", Items: items, Truncated: true}, nil
}

// AttachmentsOutput applies the common list/output caps without exposing raw
// response JSON. An absent issue remains not_found rather than an error.
func AttachmentsOutput(list AttachmentList) (map[string]any, *Error) {
	output := map[string]any{"outcome": list.Outcome, "items": list.Items}
	if list.Truncated {
		output["truncated"] = true
	}
	return CapOutput(output, "items", 0)
}

func CommentsOutput(list CommentList) (map[string]any, *Error) {
	output := map[string]any{"outcome": list.Outcome, "items": list.Items}
	if list.Truncated {
		output["truncated"] = true
	}
	return CapOutput(output, "items", 0)
}

// YouTrackAPI is the clean boundary used by deduplicated write helpers and by
// the broader YouTrack effector assignment.
type YouTrackAPI interface {
	ListAttachments(context.Context, string) (AttachmentList, *Error)
	ListComments(context.Context, string) (CommentList, *Error)
	UploadAttachment(context.Context, string, string, []byte) (Attachment, *Error)
	PostComment(context.Context, string, string) (Comment, *Error)
}

func (c *YouTrackClient) UploadAttachment(ctx context.Context, issue, name string, data []byte) (Attachment, *Error) {
	var body bytes.Buffer
	writer := multipart.NewWriter(&body)
	header := make(map[string][]string)
	header["Content-Disposition"] = []string{fmt.Sprintf(`form-data; name="upload1"; filename="%s"`, name)}
	header["Content-Type"] = []string{"image/png"}
	part, err := writer.CreatePart(header)
	if err != nil {
		return Attachment{}, Failure(ClassInvalid, CodeBadArgs)
	}
	if _, err := part.Write(data); err != nil {
		return Attachment{}, Failure(ClassInvalid, CodeBadBlob)
	}
	if err := writer.Close(); err != nil {
		return Attachment{}, Failure(ClassInvalid, CodeBadBlob)
	}
	response, failure := c.HTTP.Do(ctx, HTTPRequest{Method: http.MethodPost, Path: "/api/issues/" + issue + "/attachments",
		RouteTemplate: "/api/issues/{issue}/attachments", Query: url.Values{"fields": {"id,name,size,mimeType,removed,author(login)"}},
		Body: body.Bytes(), ContentType: writer.FormDataContentType()}, YouTrackPageCap, c.callBound(YouTrackAttachCall))
	if failure != nil {
		return Attachment{}, failure
	}
	if failure := ClassifyHTTP(response, http.MethodPost, "/api/issues/{issue}/attachments", time.Now()); failure != nil {
		return Attachment{}, failure
	}
	var raw []struct {
		ID       string    `json:"id"`
		Name     string    `json:"name"`
		Size     int64     `json:"size"`
		MIMEType string    `json:"mimeType"`
		Removed  bool      `json:"removed"`
		Author   rawAuthor `json:"author"`
	}
	if err := json.Unmarshal(response.Body, &raw); err != nil || len(raw) == 0 {
		var single struct {
			ID       string    `json:"id"`
			Name     string    `json:"name"`
			Size     int64     `json:"size"`
			MIMEType string    `json:"mimeType"`
			Removed  bool      `json:"removed"`
			Author   rawAuthor `json:"author"`
		}
		if err := json.Unmarshal(response.Body, &single); err != nil || single.ID == "" {
			return Attachment{}, Failure(ClassTransient, CodeBadAnswer)
		}
		return Attachment{ID: single.ID, Name: single.Name, Size: single.Size, MIMEType: single.MIMEType, Removed: single.Removed, Author: single.Author.Login}, nil
	}
	if raw[0].ID == "" {
		return Attachment{}, Failure(ClassTransient, CodeBadAnswer)
	}
	return Attachment{ID: raw[0].ID, Name: raw[0].Name, Size: raw[0].Size, MIMEType: raw[0].MIMEType, Removed: raw[0].Removed, Author: raw[0].Author.Login}, nil
}

func (c *YouTrackClient) PostComment(ctx context.Context, issue, text string) (Comment, *Error) {
	body, _ := json.Marshal(struct {
		Text string `json:"text"`
	}{Text: text})
	response, failure := c.HTTP.Do(ctx, HTTPRequest{Method: http.MethodPost, Path: "/api/issues/" + issue + "/comments",
		RouteTemplate: "/api/issues/{issue}/comments", Query: url.Values{"fields": {"id,text,created,deleted,author(login)"}},
		Body: body, ContentType: "application/json"}, YouTrackPageCap, c.callBound(YouTrackWriteCall))
	if failure != nil {
		return Comment{}, failure
	}
	if failure := ClassifyHTTP(response, http.MethodPost, "/api/issues/{issue}/comments", time.Now()); failure != nil {
		return Comment{}, failure
	}
	var answer struct {
		ID      string    `json:"id"`
		Text    string    `json:"text"`
		Created int64     `json:"created"`
		Deleted bool      `json:"deleted"`
		Author  rawAuthor `json:"author"`
	}
	if failure := DecodeJSON(response.Body, &answer); failure != nil || answer.ID == "" {
		return Comment{}, Failure(ClassTransient, CodeBadAnswer)
	}
	kind, marker, _ := FinalCommentMarker(answer.Text)
	return Comment{ID: answer.ID, Created: answer.Created, Deleted: answer.Deleted, Author: answer.Author.Login,
		Marker: marker, MarkerKind: kind}, nil
}

// CheckAegisID checks one project's custom-field attachment without probing
// any operation other than the create gate. The list is read as PRIM-14 reads
// a YouTrack list: $top=100, $skip advanced by 100, at most ten pages, a page
// shorter than 100 entries ends it, and every later page takes one read token
// through the operation's page acquirer. Only a list read to its end decides
// "not attached": ten full pages without the field finish transient
// list_truncated, which leaves the gate as it was (owner answer E-70 to blocker
// F-1039, option (a) of D-202, P-140, F-1040).
func (c *YouTrackClient) CheckAegisID(ctx context.Context, project string) (bool, *Error) {
	if !ValidProject(project) {
		return false, Failure(ClassInvalid, CodeBadProject)
	}
	path := "/api/admin/projects/" + project + "/customFields"
	route := "/api/admin/projects/{id}/customFields"
	for page := 0; page < YouTrackListPages; page++ {
		response, failure := c.listPage(ctx, path, route, "field(name)", page*YouTrackListPageSize)
		if failure != nil {
			return false, failure
		}
		if response.Status == http.StatusNotFound {
			return false, ClassifyHTTP(response, http.MethodGet, route, time.Now())
		}
		var fields []struct {
			Field struct {
				Name string `json:"name"`
			} `json:"field"`
		}
		if failure := DecodeJSON(response.Body, &fields); failure != nil {
			return false, failure
		}
		for _, item := range fields {
			if item.Field.Name == "Aegis ID" {
				return true, nil
			}
		}
		if len(fields) < YouTrackListPageSize {
			return false, nil
		}
	}
	return false, Failure(ClassTransient, CodeListTruncated)
}

// MarkerLine returns the exact final line for one supported marker kind.
func MarkerLine(kind, marker string) string {
	return "Aegis-" + kind + "-ID: " + marker
}

// ValidateMarker applies both the common grammar and the kind-specific prefix.
func ValidateMarker(kind, marker string) bool {
	if len(marker) < 1 || len(marker) > 128 || !regexp.MustCompile(`^[A-Za-z0-9._:-]+$`).MatchString(marker) {
		return false
	}
	switch kind {
	case "Enrichment":
		return strings.HasPrefix(marker, "v1:")
	case "Comment":
		return regexp.MustCompile(`^v2:[a-z0-9_]{1,24}:[A-Za-z0-9._-]{1,100}$`).MatchString(marker)
	default:
		return false
	}
}

// FinalCommentMarker recognizes only an exact valid marker as the last line.
func FinalCommentMarker(text string) (kind, marker string, ok bool) {
	lines := strings.Split(text, "\n")
	last := lines[len(lines)-1]
	for _, candidate := range []string{"Enrichment", "Comment"} {
		prefix := "Aegis-" + candidate + "-ID: "
		if strings.HasPrefix(last, prefix) {
			value := strings.TrimPrefix(last, prefix)
			if ValidateMarker(candidate, value) {
				return candidate, value, true
			}
		}
	}
	return "", "", false
}

// ValidateCommentText enforces UTF-8/control limits and rejects every
// Aegis-*-ID-looking input line case-insensitively.
func ValidateCommentText(text string) *Error {
	if len(text) > 16<<10 || !utf8.ValidString(text) {
		return Failure(ClassInvalid, CodeBadText)
	}
	for _, r := range text {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return Failure(ClassInvalid, CodeBadText)
		}
	}
	for _, line := range strings.Split(text, "\n") {
		lower := strings.ToLower(line)
		if !strings.HasPrefix(lower, "aegis-") {
			continue
		}
		firstSpace := strings.IndexByte(lower, ' ')
		marker := strings.Index(lower, "-id:")
		if marker >= 0 && (firstSpace < 0 || marker < firstSpace) {
			return Failure(ClassInvalid, CodeMarkerInText)
		}
	}
	return nil
}
