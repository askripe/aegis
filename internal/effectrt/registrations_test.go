package effectrt

import (
	"os"
	"reflect"
	"sort"
	"strings"
	"testing"

	"github.com/askripe/aegis/internal/grafanalib"
)

// The registrations member of EFC-15 in the form of the owner's answer E-50
// to F-1009 (amendment P-69): a list of {target, entries}, entries a CEL
// expression over settings and, for a type that declares import, imports,
// returning a map from local id to entry; the loader evaluates it once the
// settings are validated and prefixes every id with the process type.

func probeRegistrationsYAML(member string) string {
	text := strings.Replace(rootYAML("  start: '{\"state\":\"idle\"}'"), "name: enrich", "name: probe", 1)
	return strings.Replace(text, "max_slots: 8",
		"settings: {file: probe.yaml, schema: probe.schema.json}\n"+member+"max_slots: 8", 1)
}

// TestEFC15RegistrationsDeclaration checks the definition grammar of the
// member: the list form loads, the former target -> id-list map does not, and
// a target, an entries expression and the settings requirement are checked at
// load like every other member (a definition error stops the load, PRC-1).
func TestEFC15RegistrationsDeclaration(t *testing.T) {
	valid := "registrations:\n  - target: metrics\n    entries: '{\"a\": {\"x\": 1}}'\n"
	t.Run("list form parses", func(t *testing.T) {
		def, err := ParseDefinition([]byte(probeRegistrationsYAML(valid)), "probe.yaml")
		if err != nil {
			t.Fatalf("valid registrations must parse: %v", err)
		}
		if len(def.Registrations) != 1 || def.Registrations[0].Target != "metrics" || def.Registrations[0].program == nil {
			t.Fatalf("registration not compiled: %#v", def.Registrations)
		}
	})
	failures := []struct {
		name   string
		member string
		want   string
	}{
		{"former map form", "registrations:\n  metrics: [probe.a.b]\n", "cannot unmarshal"},
		{"unknown member", "registrations:\n  - target: metrics\n    entries: '{}'\n    ids: [probe.a]\n", "field ids not found"},
		{"invalid target", "registrations:\n  - target: 'metrics.evil'\n    entries: '{}'\n", "invalid registration target"},
		{"duplicate target", "registrations:\n  - target: metrics\n    entries: '{}'\n  - target: metrics\n    entries: '{}'\n", "registration target metrics is declared twice"},
		{"empty entries", "registrations:\n  - target: metrics\n    entries: ''\n", "declares no entries expression"},
		{"root outside settings", "registrations:\n  - target: metrics\n    entries: 'data.x'\n", "registration metrics entries"},
		{"imports without import", "registrations:\n  - target: metrics\n    entries: 'imports.grafana'\n", "registration metrics entries"},
		{"function outside the surface", "registrations:\n  - target: metrics\n    entries: 'lists.range(3)'\n", "registration metrics entries"},
	}
	for _, failure := range failures {
		t.Run(failure.name, func(t *testing.T) {
			_, err := ParseDefinition([]byte(probeRegistrationsYAML(failure.member)), "probe.yaml")
			if err == nil || !strings.Contains(err.Error(), failure.want) {
				t.Fatalf("want an error containing %q, got %v", failure.want, err)
			}
		})
	}
	t.Run("declaration without settings fails", func(t *testing.T) {
		text := strings.Replace(probeRegistrationsYAML(valid), "settings: {file: probe.yaml, schema: probe.schema.json}\n", "", 1)
		_, err := ParseDefinition([]byte(text), "probe.yaml")
		if err == nil || !strings.Contains(err.Error(), "registrations require settings") {
			t.Fatalf("declaration without settings must fail: %v", err)
		}
	})
}

func probeRegistrationRoot(t *testing.T, member, settings string) string {
	t.Helper()
	root := t.TempDir()
	writeFixture(t, root, "processes/probe.yaml", probeRegistrationsYAML(member))
	writeFixture(t, root, "settings/probe.yaml", settings)
	writeFixture(t, root, "settings/probe.schema.json", `{"type":"object","required":["items"],"properties":{"items":{"type":"array"}}}`)
	return root
}

// TestEFC15RegistrationEntriesEvaluated checks the loader side: any type with
// settings may declare registrations (no Go builder is registered for probe),
// the entries are evaluated over the validated settings and imports and
// carried with the type prefix, and an expression that fails, returns no map,
// yields an id outside [a-z0-9_.-]{1,64} or an entry that is not an object
// disables only that type with a registrations: reason naming the target.
func TestEFC15RegistrationEntriesEvaluated(t *testing.T) {
	member := "registrations:\n  - target: metrics\n    entries: 'settings.items.transformMapEntry(i, v, {\"p.\" + v.id: {\"text\": v.text}})'\n"
	settings := "items:\n  - {id: a, text: one}\n  - {id: b, text: two}\n"
	t.Run("entries derive from settings", func(t *testing.T) {
		loaded, err := LoadDefinitions(probeRegistrationRoot(t, member, settings), LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if reason, disabled := loaded.Disabled["probe"]; disabled {
			t.Fatalf("probe disabled: %s", reason)
		}
		if got := loaded.Registrations["probe"]["metrics"]; !reflect.DeepEqual(got, []string{"probe.p.a", "probe.p.b"}) {
			t.Fatalf("full ids = %v", got)
		}
		if got := loaded.RegistrationEntries["probe"]["metrics"]["p.b"]; !reflect.DeepEqual(got, map[string]any{"text": "two"}) {
			t.Fatalf("entry p.b = %#v", got)
		}
	})
	t.Run("imports reach the expression", func(t *testing.T) {
		withImport := "import: [mod]\nregistrations:\n  - target: metrics\n    entries: '{\"a\": {\"uid\": imports.mod.uid, \"n\": size(settings.items)}}'\n"
		root := probeRegistrationRoot(t, withImport, settings)
		writeFixture(t, root, "variables/mod.yaml", "kind: variables\nname: mod\nvalues:\n  uid: u-1\n")
		loaded, err := LoadDefinitions(root, LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if reason, disabled := loaded.Disabled["probe"]; disabled {
			t.Fatalf("probe disabled: %s", reason)
		}
		if got := loaded.RegistrationEntries["probe"]["metrics"]["a"]; !reflect.DeepEqual(got, map[string]any{"uid": "u-1", "n": int64(2)}) {
			t.Fatalf("entry a = %#v", got)
		}
	})
	disabled := []struct {
		name     string
		member   string
		settings string
		want     string
	}{
		{"duplicate local id fails the evaluation", member, "items:\n  - {id: a, text: one}\n  - {id: a, text: two}\n", "registration target metrics: entries evaluation failed"},
		{"a list is not a map", "registrations:\n  - target: metrics\n    entries: 'settings.items'\n", settings, "registration target metrics: entries must be a map"},
		{"local id outside the grammar", "registrations:\n  - target: metrics\n    entries: '{\"Bad/ID\": {}}'\n", settings, "local id \"Bad/ID\" does not match"},
		{"entry that is not an object", "registrations:\n  - target: logs\n    entries: '{\"a\": 1}'\n", settings, "registration target logs: entry probe.a is not an object"},
	}
	for _, testCase := range disabled {
		t.Run(testCase.name, func(t *testing.T) {
			loaded, err := LoadDefinitions(probeRegistrationRoot(t, testCase.member, testCase.settings), LoadOptions{})
			if err != nil {
				t.Fatal(err)
			}
			reason, off := loaded.Disabled["probe"]
			if !off || !strings.HasPrefix(reason, "registrations:") || !strings.Contains(reason, testCase.want) {
				t.Fatalf("want a registrations: reason containing %q, got %q (disabled %v)", testCase.want, reason, off)
			}
			if _, present := loaded.RegistrationEntries["probe"]; present {
				t.Fatal("a failed evaluation must not leave entries behind")
			}
			if _, present := loaded.Registrations["probe"]; present {
				t.Fatal("a failed evaluation must not leave ids behind")
			}
		})
	}
	t.Run("rejected settings evaluate nothing", func(t *testing.T) {
		loaded, err := LoadDefinitions(probeRegistrationRoot(t, member, "other: 1\n"), LoadOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if reason := loaded.Disabled["probe"]; !strings.HasPrefix(reason, "settings:") {
			t.Fatalf("schema rejection must disable probe by settings: %q", reason)
		}
		if _, present := loaded.Registrations["probe"]; present {
			t.Fatal("rejected settings must not produce registrations")
		}
	})
}

// shippedEnrichRoot copies the shipped enrich definition (with no callable
// targets, which this package does not load), its settings and the grafana
// variables module into a fresh procedures root.
func shippedEnrichRoot(t *testing.T, settings, variables string) string {
	t.Helper()
	raw, err := os.ReadFile("../../procedures/processes/enrich.yaml")
	if err != nil {
		t.Fatal(err)
	}
	definition := strings.Replace(string(raw), "targets: [context_alert, compare_past_period, snapshot_active_alerts, ticket_note]", "targets: []", 1)
	if definition == string(raw) {
		t.Fatal("targets patch did not apply")
	}
	root := t.TempDir()
	writeFixture(t, root, "processes/enrich.yaml", definition)
	writeFixture(t, root, "settings/enrichment.yaml", settings)
	writeFixture(t, root, "settings/enrichment.schema.json", shippedSchema(t))
	writeFixture(t, root, "variables/grafana.yaml", variables)
	return root
}

func shippedVariables(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../procedures/variables/grafana.yaml")
	if err != nil {
		t.Fatal(err)
	}
	return string(raw)
}

// expectedEnrichEntries is the oracle of the removed Go builder: every
// effective query item of every profile, base and repeat lists, under
// <profile>.<item id> with the expanded template, split by query kind. The
// enrich definition declares both targets (owner answer E-66 to F-1031,
// option (b)), so a kind without items is an empty map.
func expectedEnrichEntries(t *testing.T, settings string, opts grafanalib.LoadOptions) map[string]map[string]any {
	t.Helper()
	document := loadYAMLMap(t, []byte(settings))
	loaded, err := grafanalib.LoadDocumentSettings(document, opts)
	if err != nil {
		t.Fatal(err)
	}
	out := map[string]map[string]any{"metrics": {}, "logs": {}}
	for _, profile := range loaded.Effective {
		for _, items := range [][]grafanalib.Item{profile.Items, profile.Repeat.Items} {
			for _, item := range items {
				if item.Query == nil {
					continue
				}
				kind := "metrics"
				if item.Query.Kind == "logs_range" {
					kind = "logs"
				}
				local := profile.Name + "." + item.ID
				entry := map[string]any{"id": "enrich." + local, "kind": kind,
					"datasource": item.Query.Datasource, "template": item.Query.Template}
				if uid, additional := opts.AdditionalDatasources[item.Query.Datasource]; additional {
					entry["datasource_uid"] = uid
				}
				if out[kind] == nil {
					out[kind] = map[string]any{}
				}
				out[kind][local] = entry
			}
		}
	}
	return out
}

// TestEFC15ShippedEnrichRegistrationEntries runs the generated entries
// expressions of the shipped enrich definition through the production loader:
// they yield exactly the entries the former Go builder derived from the
// shipped settings (expanded templates, GRL-26), and every id of the settings
// is registered once.
func TestEFC15ShippedEnrichRegistrationEntries(t *testing.T) {
	t.Cleanup(func() { RegisterSettingsValidator("enrich", nil) })
	registerEnrichDomainLinks()
	loaded, err := LoadDefinitions(shippedEnrichRoot(t, shippedSettings(t), shippedVariables(t)), LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	if reason, disabled := loaded.Disabled["enrich"]; disabled {
		t.Fatalf("enrich disabled: %s", reason)
	}
	opts := grafanalib.LoadOptions{Datasources: map[string]string{"vm": "victoria-logs-metrics"}, GrafanaBaseURL: "https://grafana.example"}
	want := expectedEnrichEntries(t, shippedSettings(t), opts)
	got := loaded.RegistrationEntries["enrich"]
	if !reflect.DeepEqual(got, want) {
		t.Fatalf("CEL entries differ from the settings derivation:\n got %#v\nwant %#v", got, want)
	}
	ids := templateIDsOf(t, shippedSettings(t))
	for target, list := range ids {
		unique := map[string]bool{}
		for _, id := range list {
			unique[id] = true
		}
		expected := make([]string, 0, len(unique))
		for id := range unique {
			expected = append(expected, id)
		}
		sort.Strings(expected)
		if !reflect.DeepEqual(loaded.Registrations["enrich"][target], expected) {
			t.Fatalf("target %s ids = %v, want %v", target, loaded.Registrations["enrich"][target], expected)
		}
	}
	if len(got["metrics"]) == 0 {
		t.Fatal("the shipped settings register no metrics template")
	}
	for local, raw := range got["metrics"] {
		if strings.Contains(raw.(map[string]any)["template"].(string), "${") {
			t.Fatalf("registered template %s is not expanded", local)
		}
	}
}

// TestEFC15ShippedEnrichAdditionalDatasourceUID covers E-41 through the
// entries expression: the uid of an additional datasource of the imported
// grafana module reaches the registration entry as datasource_uid, and an
// entry of a base alias carries none.
func TestEFC15ShippedEnrichAdditionalDatasourceUID(t *testing.T) {
	opts := grafanalib.LoadOptions{Datasources: map[string]string{"vm": "victoria-logs-metrics"},
		GrafanaBaseURL: "https://grafana.example", AdditionalDatasources: map[string]string{"vm_extra": "extra-uid"}}
	RegisterSettingsValidator("enrich", DomainSettingsValidator(grafanalib.EnrichSettingsValidator(opts)))
	t.Cleanup(func() { RegisterSettingsValidator("enrich", nil) })
	settings := strings.Replace(shippedSettings(t), "datasource: vm, kind: metrics_range, title: scrape status", "datasource: vm_extra, kind: metrics_range, title: scrape status", 1)
	if settings == shippedSettings(t) {
		t.Fatal("datasource patch did not apply")
	}
	variables := shippedVariables(t) + "    vm_extra: {uid: extra-uid, type: prometheus}\n"
	loaded, err := LoadDefinitions(shippedEnrichRoot(t, settings, variables), LoadOptions{})
	if err != nil {
		t.Fatalf("LoadDefinitions: %v", err)
	}
	if reason, disabled := loaded.Disabled["enrich"]; disabled {
		t.Fatalf("enrich disabled: %s", reason)
	}
	got := loaded.RegistrationEntries["enrich"]
	if want := expectedEnrichEntries(t, settings, opts); !reflect.DeepEqual(got, want) {
		t.Fatalf("CEL entries differ from the settings derivation:\n got %#v\nwant %#v", got, want)
	}
	found := 0
	for local, raw := range got["metrics"] {
		entry := raw.(map[string]any)
		if entry["datasource"] == "vm_extra" {
			if entry["datasource_uid"] != "extra-uid" {
				t.Fatalf("entry %s lacks the additional uid: %#v", local, entry)
			}
			found++
		} else if _, has := entry["datasource_uid"]; has {
			t.Fatalf("a base alias entry %s must not carry datasource_uid: %#v", local, entry)
		}
	}
	if found == 0 {
		t.Fatal("no registration entry carries the additional uid")
	}
}
