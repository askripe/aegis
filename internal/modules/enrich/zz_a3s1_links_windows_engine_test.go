package enrich

// GRL-16 and GRL-19 scenarios that the deleted Go copies (grafanalib
// LinkDashboard, LinkExplore, ItemWindow, FrozenAlertWindow) used to assert,
// now asserted on the real enrich engine with the shipped settings (A3.1, U4).
// The file name avoids a trailing _windows element, which Go would treat as a
// GOOS build constraint.

import (
	"net/url"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/effectrt"
)

// Frozen times of the 2026-11-22 scenarios, written as literals.
const (
	a3u4MS0900     int64 = 1795338000000
	a3u4MS0915     int64 = 1795338900000
	a3u4MS1000     int64 = 1795341600000
	a3u4MS1007     int64 = 1795342020000
	a3u4MS1015     int64 = 1795342500000
	a3u4MS1031     int64 = 1795343460000
	a3u4MS1131     int64 = 1795347060000
	a3u4MS1200     int64 = 1795348800000
	a3u4MS1300     int64 = 1795352400000
	a3u4MS0900Prev int64 = 1795251600000 // 2026-11-21T09:00Z, the 24h comparison
	a3u4MS1015Prev int64 = 1795256100000 // 2026-11-21T10:15Z
)

func a3u4SetWindow(t *testing.T, settings map[string]any, key, value string) {
	t.Helper()
	defaults, _ := settings["defaults"].(map[string]any)
	window, ok := defaults["window"].(map[string]any)
	if !ok {
		t.Fatalf("expanded settings carry no defaults.window: %#v", settings["defaults"])
	}
	window[key] = value
}

func a3u4Window(t *testing.T, item map[string]any) [2]int64 {
	t.Helper()
	return [2]int64{number64(item["from_ms"]), number64(item["to_ms"])}
}

// TestGRL16LinkAuthorityAndExploreStateOnRealEngine covers GRL-16 on the real
// enrich engine: every dashboard link keeps the grafana_base authority and
// carries a URL-valued label only as a decodable var- query value; Explore
// state is compact JSON holding the frozen window and the registered template
// id, never query text or label values; credential-bearing or malformed bases
// disable enrich at load.
func TestGRL16LinkAuthorityAndExploreStateOnRealEngine(t *testing.T) {
	const evil = "https://evil.example/x"
	settings, _ := loadShippedEngineSettings(t)
	r := newEnrichRig(t, settings)
	at := mustTime(t, "2026-11-22T10:00:00Z")
	r.mustApplyStart("aegis.ticket", "T-links", "T-links", shippedEvent("T-links", majorAlert, map[string]string{"client_id": evil}), at)
	items := planItems(t, r.record("T-links"), "full")

	t.Run("label carrying URL stays a decodable var query value on every dashboard link", func(t *testing.T) {
		for _, tc := range []struct {
			id, path string
			from, to int64
		}{
			{"p-flow", "/d/example-v2-orders", a3u4MS0900, a3u4MS1015},
			{"l-svc", "/d/example-v2-svc-router", a3u4MS0900, a3u4MS1015},
			{"l-logs", "/d/example-v2-logs", a3u4MS0900, a3u4MS1015},
			{"cmp", "/d/example-v2-orders", a3u4MS0900Prev, a3u4MS1015Prev},
		} {
			raw, _ := findPlanItem(t, items, tc.id)["link"].(string)
			line := strings.Split(raw, "\n")[0]
			u, err := url.Parse(line)
			if err != nil {
				t.Fatalf("%s link does not parse: %v (%s)", tc.id, err, line)
			}
			if u.Scheme != "https" || u.Host != "grafana.example" || u.User != nil || u.Path != tc.path {
				t.Fatalf("%s link authority/path = %s://%s%s user=%v, want https://grafana.example%s", tc.id, u.Scheme, u.Host, u.Path, u.User, tc.path)
			}
			query := u.Query()
			if query.Get("var-client_id") != evil || query.Get("var-namespace") != "prod" {
				t.Fatalf("%s vars = %v", tc.id, query)
			}
			if query.Get("from") != strconv.FormatInt(tc.from, 10) || query.Get("to") != strconv.FormatInt(tc.to, 10) {
				t.Fatalf("%s frozen window = from %s to %s, want %d..%d", tc.id, query.Get("from"), query.Get("to"), tc.from, tc.to)
			}
			if strings.Contains(line, evil) || !strings.Contains(line, "var-client_id=https%3A%2F%2Fevil.example%2Fx") {
				t.Fatalf("%s label URL escaped the encoded query: %s", tc.id, line)
			}
		}
	})

	t.Run("Explore state is compact JSON with the frozen window and template id", func(t *testing.T) {
		raw, _ := findPlanItem(t, items, "cmp")["link"].(string)
		lines := strings.Split(raw, "\n")
		if len(lines) != 2 {
			t.Fatalf("comparison links = %q, want dashboard and Explore lines", raw)
		}
		u, err := url.Parse(lines[1])
		if err != nil || u.Scheme != "https" || u.Host != "grafana.example" || u.User != nil || u.Path != "/explore" || len(u.Query()) != 1 {
			t.Fatalf("Explore link = %s (%v)", lines[1], err)
		}
		const wantState = `{"datasource":"vm","range":{"from":1795251600000,"to":1795256100000},"template_id":"enrich.example-rt-order-exec-latency.q-latency"}`
		if left := u.Query().Get("left"); left != wantState {
			t.Fatalf("Explore state = %s, want compact %s", left, wantState)
		}
		if strings.Contains(lines[1], "evil") || strings.Contains(lines[1], "mean5m") || strings.Contains(lines[1], "selector") {
			t.Fatalf("Explore link carries label values or query text: %s", lines[1])
		}

		// The explore item itself is rendered in the ticket note over the
		// unshifted frozen window [09:00, 10:15] through its dedicated link field.
		wantLink := findPlanItem(t, items, "x-latency")["link"].(string)
		r.completeCommands(r.takeCommands(), at)
		var note *effectrt.Command
		for _, command := range r.takeCommands() {
			if commandModule(command) == "ticket_note" {
				command := command
				note = &command
			}
		}
		if note == nil {
			t.Fatal("no ticket_note command after the plan items completed")
		}
		exploreItem := noteItemByID(t, *note, "x-latency")
		if exploreItem["text"] != "" || exploreItem["link"] != wantLink {
			t.Fatalf("Explore note item = %#v, want dedicated link %q", exploreItem, wantLink)
		}
	})

	t.Run("credential bearing and malformed bases disable enrich at load", func(t *testing.T) {
		registerProductionLinks()
		shipped, err := os.ReadFile("../../../procedures/settings/enrichment.yaml")
		if err != nil {
			t.Fatal(err)
		}
		const baseLine = "grafana_base: https://grafana.example "
		if !strings.Contains(string(shipped), baseLine) {
			t.Fatalf("shipped settings lost the line %q", baseLine)
		}
		for _, base := range []string{"https://user:secret@grafana.example", "not-a-url", "https://grafana.example?token=secret", "https://grafana.example#frag"} {
			t.Run(base, func(t *testing.T) {
				root := filepath.Join(t.TempDir(), "procedures")
				if err := os.CopyFS(root, os.DirFS("../../../procedures")); err != nil {
					t.Fatal(err)
				}
				mutated := strings.Replace(string(shipped), baseLine, "grafana_base: '"+base+"' ", 1)
				if err := os.WriteFile(filepath.Join(root, "settings", "enrichment.yaml"), []byte(mutated), 0o600); err != nil {
					t.Fatal(err)
				}
				loaded, err := effectrt.LoadDefinitions(root, effectrt.LoadOptions{})
				if err != nil {
					t.Fatalf("LoadDefinitions: %v", err)
				}
				reason, disabled := loaded.Disabled["enrich"]
				if !disabled || !strings.Contains(reason, "links.grafana_base") {
					t.Fatalf("base %q: enrich disabled=%v reason=%q, want disabled naming links.grafana_base", base, disabled, reason)
				}
			})
		}
	})
}

// TestGRL19WindowClampAndFrozenAlertWindowOnRealEngine covers GRL-19 on the
// real enrich engine: every window kind (alert, lookback:<dur>,
// since_previous) clamps to window.max by moving from later while keeping to;
// the frozen alert window takes the after, after_cap and late-event branches
// from event times only.
func TestGRL19WindowClampAndFrozenAlertWindowOnRealEngine(t *testing.T) {
	t.Run("every kind clamps by moving from later", func(t *testing.T) {
		settings, _ := loadShippedEngineSettings(t)
		pilot, _ := settings["pilot"].(map[string]any)
		pilot["profiles"] = append(pilot["profiles"].([]any), "example-rt-client-disconnects")
		a3u4SetWindow(t, settings, "max", "1h0m0s")
		r := newEnrichRig(t, settings)
		at := mustTime(t, "2026-11-22T10:00:00Z")

		r.mustApplyStart("aegis.ticket", "T-alert", "T-alert", shippedEvent("T-alert", majorAlert, nil), at)
		if got := a3u4Window(t, findPlanItem(t, planItems(t, r.record("T-alert"), "full"), "p-flow")); got != [2]int64{a3u4MS0915, a3u4MS1015} {
			t.Fatalf("alert kind window = %v, want [09:15, 10:15] (75m clamped to 1h)", got)
		}
		r.takeCommands()

		r.mustApplyStart("aegis.ticket", "T-look", "T-look", shippedEvent("T-look", disconnMajor, nil), at)
		if got := a3u4Window(t, findPlanItem(t, planItems(t, r.record("T-look"), "full"), "q-disc")); got != [2]int64{a3u4MS0915, a3u4MS1015} {
			t.Fatalf("lookback:1h window = %v, want [09:15, 10:15] (75m clamped to 1h)", got)
		}
		r.takeCommands()

		since := newEnrichRig(t, settings)
		since.mustApplyStart("aegis.ticket", "T-since", "T-since", shippedEvent("T-since", majorAlert, nil), at)
		since.completePlan("T-since", at)
		since.clock.Set(mustTime(t, "2026-11-22T11:31:00Z"))
		repeat := shippedEvent("T-since", majorAlert, nil)
		repeat["status"] = "firing"
		repeat["created_at"] = "2026-11-22T11:31:00Z"
		since.mustDeliver("aegis.ticket.repeat", "rep-since-1", repeat, mustTime(t, "2026-11-22T11:31:00Z"))
		if got := a3u4Window(t, findPlanItem(t, planItems(t, since.record("T-since"), "slice-1"), "p-flow")); got != [2]int64{a3u4MS1031, a3u4MS1131} {
			t.Fatalf("since_previous window = %v, want [10:31, 11:31] (10:00..11:31 clamped to 1h)", got)
		}
	})

	t.Run("frozen alert window branches use event times only", func(t *testing.T) {
		for _, tc := range []struct {
			name, createdAt, clock string
			window                 map[string]string
			want                   [2]int64
		}{
			{"after bound for an early ticket", "2026-11-22T10:10:00Z", "2026-11-22T10:10:00Z", nil, [2]int64{a3u4MS0900, a3u4MS1015}},
			{"after cap binds", "2026-11-22T10:02:00Z", "2026-11-22T10:02:00Z", map[string]string{"after_cap": "5m0s"}, [2]int64{a3u4MS0900, a3u4MS1007}},
			{"late event reaches its own creation", "2026-11-22T13:00:00Z", "2026-11-22T13:00:00Z", nil, [2]int64{a3u4MS0900, a3u4MS1300}},
			{"late event clamped by moving from later", "2026-11-22T13:00:00Z", "2026-11-22T13:00:00Z", map[string]string{"max": "1h0m0s"}, [2]int64{a3u4MS1200, a3u4MS1300}},
			{"engine clock does not move the window", "2026-11-22T10:10:00Z", "2026-11-22T10:40:00Z", nil, [2]int64{a3u4MS0900, a3u4MS1015}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				settings, _ := loadShippedEngineSettings(t)
				for key, value := range tc.window {
					a3u4SetWindow(t, settings, key, value)
				}
				r := newEnrichRig(t, settings)
				clock := mustTime(t, tc.clock)
				r.clock.Set(clock)
				event := shippedEvent("T-frozen", majorAlert, nil)
				event["created_at"] = tc.createdAt
				r.mustApplyStart("aegis.ticket", "T-frozen", "T-frozen", event, clock)
				record := r.record("T-frozen")
				requireDecision(t, record, "started", "")
				if got := a3u4Window(t, findPlanItem(t, planItems(t, record, "full"), "p-flow")); got != tc.want {
					t.Fatalf("frozen alert window = %v, want %v (starts 10:00, created %s)", got, tc.want, tc.createdAt)
				}
			})
		}
	})
}
