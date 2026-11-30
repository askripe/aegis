package ticket

import (
	"context"
	"encoding/json"
	"log/slog"
	"net/url"
	"testing"
	"time"

	"github.com/askripe/aegis/internal/effector"
	"github.com/askripe/aegis/internal/effectors/youtrack"
	"github.com/askripe/aegis/internal/testyt"
)

// getIssueFields is the field list of the YTE-4 request
// (openspec/changes/add-aegis-v2/specs/youtrack-effector/spec.md, YTE-4).
const getIssueFields = "id,idReadable,summary,created,updated,resolved,reporter(login),project(shortName),customFields(name,value(name,login,text)),links(direction,linkType(name,sourceToTarget,targetToSource),issues(idReadable))"

// effectorGetIssueOutput runs the real youtrack.get_issue operation of the
// YouTrack effector (the handler cmd/aegis wires) against a fake YouTrack on
// 127.0.0.1 and returns its result output, so the ticket process is fed the
// exact output shape production delivers (outcome "ok" or "not_found").
// resolved nil answers an unresolved issue; absent answers 404.
func effectorGetIssueOutput(t *testing.T, issue string, resolved any, absent bool) map[string]any {
	t.Helper()
	server := testyt.Start(t)
	path := "/api/issues/" + issue + "?" + url.Values{"fields": {getIssueFields}}.Encode()
	if absent {
		server.Set(path, testyt.Answer{Status: 404, Body: `{}`})
	} else {
		body, err := json.Marshal(map[string]any{"id": "2-12", "idReadable": issue, "summary": "ticket", "created": int64(1795400000000),
			"updated": int64(1795400000000), "resolved": resolved, "reporter": map[string]any{"login": "aegis-bot"},
			"project": map[string]any{"shortName": "SRE"}, "customFields": []any{}, "links": []any{}})
		if err != nil {
			t.Fatal(err)
		}
		server.Set(path, testyt.Answer{Body: string(body)})
	}
	external, err := youtrack.New(youtrack.Config{BaseURL: server.URL(), Projects: []string{"SRE"}, Logger: slog.New(slog.DiscardHandler)})
	if err != nil {
		t.Fatal(err)
	}
	external.SetOwnLogin("aegis-bot")
	operation, ok := external.Operation("get_issue")
	if !ok {
		t.Fatal("youtrack effector has no get_issue operation")
	}
	now := time.Now()
	result := operation.Execute(context.Background(), effector.Request{Attempt: 1, Command: effector.Command{
		V: 1, Kind: "command", CmdID: "poll-cmd", Target: "youtrack", Op: "get_issue",
		Args: map[string]any{"issue": issue}, IssuedAt: now, NotAfter: now.Add(time.Hour)}})
	if result.Failure != nil {
		t.Fatalf("real get_issue failed: %#v", result.Failure)
	}
	// Normalise through JSON as the result travels on the bus.
	encoded, err := json.Marshal(result.Output)
	if err != nil {
		t.Fatal(err)
	}
	var output map[string]any
	if err := json.Unmarshal(encoded, &output); err != nil {
		t.Fatal(err)
	}
	if output["outcome"] == nil {
		t.Fatalf("real get_issue output carries no outcome: %#v", output)
	}
	return output
}
