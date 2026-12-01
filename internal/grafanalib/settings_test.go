package grafanalib

import (
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"gopkg.in/yaml.v3"
)

const shippedSettingsPath = "../../procedures/settings/enrichment.yaml"

func shippedYAML(t *testing.T) []byte {
	t.Helper()
	raw, err := os.ReadFile(shippedSettingsPath)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}

func shippedLoadOptions() LoadOptions {
	return LoadOptions{Datasources: map[string]string{"vm": "vm-main"}, GrafanaBaseURL: "https://grafana.example"}
}

func loadShipped(t *testing.T) (*Settings, []TemplateRegistration) {
	t.Helper()
	return loadShippedMutation(t, nil)
}

func loadShippedMutation(t *testing.T, mutate func(*Settings)) (*Settings, []TemplateRegistration) {
	t.Helper()
	raw := shippedYAML(t)
	if mutate != nil {
		s, err := LoadSettings(raw, shippedLoadOptions())
		if err != nil {
			t.Fatalf("load fixture before mutation: %v", err)
		}
		mutate(s)
		raw, err = yaml.Marshal(s)
		if err != nil {
			t.Fatal(err)
		}
	}
	registrations := []TemplateRegistration{}
	opts := shippedLoadOptions()
	opts.Register = func(r TemplateRegistration) error {
		registrations = append(registrations, r)
		return nil
	}
	s, err := LoadSettings(raw, opts)
	if err != nil {
		t.Fatalf("load shipped settings: %v", err)
	}
	return s, registrations
}

func loadShippedError(t *testing.T, mutate func(*Settings)) error {
	t.Helper()
	s, err := LoadSettings(shippedYAML(t), shippedLoadOptions())
	if err != nil {
		t.Fatalf("load fixture before mutation: %v", err)
	}
	mutate(s)
	raw, err := yaml.Marshal(s)
	if err != nil {
		t.Fatal(err)
	}
	_, err = LoadSettings(raw, shippedLoadOptions())
	if err == nil {
		t.Fatal("mutated settings unexpectedly loaded")
	}
	return err
}

func effectiveByName(t *testing.T, s *Settings, name string) *EffectiveProfile {
	t.Helper()
	for i := range s.Effective {
		if s.Effective[i].Name == name {
			return &s.Effective[i]
		}
	}
	t.Fatalf("effective profile %s not found", name)
	return nil
}

func TestGRL17SettingsModel(t *testing.T) {
	s, _ := loadShipped(t)
	t.Run("Major Critical pair shares one effective profile", func(t *testing.T) {
		p := effectiveByName(t, s, "example-rt-order-exec-latency")
		var alertnames []string
		for _, m := range p.Match {
			alertnames = append(alertnames, m.Alertnames...)
		}
		for _, alert := range []string{"ExampleRouterOrderExecutionLatencyMajor", "ExampleRouterOrderExecutionLatencyCritical"} {
			if !slices.Contains(alertnames, alert) {
				t.Fatalf("effective profile %s does not match %s: %v", p.Name, alert, alertnames)
			}
		}
		if len(p.Items) == 0 {
			t.Fatal("effective profile has no items")
		}
	})
	t.Run("maps merge and profile lists replace family lists", func(t *testing.T) {
		p := effectiveByName(t, s, "example-gw-lp-disconnects")
		if p.Vars["namespace"] != "prod" || p.Vars["lp_id"] != "label:lp_id" || !reflect.DeepEqual(p.RequiredVars, []string{"lp_id"}) {
			t.Fatalf("effective vars = %#v, required = %#v", p.Vars, p.RequiredVars)
		}
		if len(p.Items) != 5 || p.Items[1].ID != "p-session" {
			t.Fatalf("profile item replacement not applied: %#v", p.Items)
		}
	})
	t.Run("forbidden global field rejected", func(t *testing.T) {
		raw := append(shippedYAML(t), []byte("storm_guard: {}\n")...)
		if _, err := LoadSettings(raw, shippedLoadOptions()); err == nil || !strings.Contains(err.Error(), "storm_guard") {
			t.Fatalf("unknown global field error = %v", err)
		}
	})
}

func TestGRL18QueryTemplatesAndRegistration(t *testing.T) {
	s, registrations := loadShipped(t)
	t.Run("registrations are expanded and kind derived", func(t *testing.T) {
		if len(registrations) == 0 {
			t.Fatal("no templates registered")
		}
		found := map[string]TemplateRegistration{}
		for _, r := range registrations {
			found[r.ID] = r
			if r.Kind != "metrics" && r.Kind != "logs" {
				t.Fatalf("bad kind for %s: %s", r.ID, r.Kind)
			}
			if strings.Contains(r.Text, "${") {
				t.Fatalf("unexpanded reference in %s", r.ID)
			}
		}
		if !strings.Contains(found["enrich.example-rt-order-exec-latency.q-latency"].Text, "example:rt_order_execution") {
			t.Fatalf("unexpected router registration: %#v", found["enrich.example-rt-order-exec-latency.q-latency"])
		}
		_ = s
	})
	t.Run("quote in label stays raw at module boundary", func(t *testing.T) {
		args := queryArgs("metrics_range")
		args["params"].(map[string]any)["matchers"] = map[string]any{"client_id": `a"b`}
		args["params"].(map[string]any)["step_s"] = int64(30)
		r := newModuleRig(t, "query_run_summarize")
		r.start(t, args)
		call := requireOneCommand(t, r, "metrics.query_range", "query")
		matchers, ok := call.Command.Args["matchers"].(map[string]any)
		if !ok || len(matchers) != 1 || matchers["client_id"] != `a"b` {
			t.Fatalf("matcher was escaped or changed by the module: %#v", call.Command.Args["matchers"])
		}
		for _, forbidden := range []string{"query", "template", "text", "expr"} {
			if _, exists := call.Command.Args[forbidden]; exists {
				t.Fatalf("raw query field %s reached primitive args: %#v", forbidden, call.Command.Args)
			}
		}
		if integerValue(t, call.Command.Args["window"].(map[string]any)["step_s"]) != 30 {
			t.Fatalf("window = %#v", call.Command.Args["window"])
		}
	})
	t.Run("nested load time reference rejected naming params key", func(t *testing.T) {
		err := loadShippedError(t, func(s *Settings) { s.Profiles[0].Params["key"] = "${label.lp_id}" })
		if !strings.Contains(err.Error(), "params.key") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("non grammar placeholder rejected naming template id", func(t *testing.T) {
		err := loadShippedError(t, func(s *Settings) {
			f := s.Families["order-latency"]
			f.Items[1].Query.Template = "up{{{matchers}}}"
			s.Families["order-latency"] = f
		})
		if !strings.Contains(err.Error(), "enrich.example-rt-order-exec-latency.q-latency") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("registration failure invalidates settings", func(t *testing.T) {
		opts := shippedLoadOptions()
		opts.Register = func(r TemplateRegistration) error { return os.ErrPermission }
		if _, err := LoadSettings(shippedYAML(t), opts); err == nil || !strings.Contains(err.Error(), "registration failed") {
			t.Fatalf("registration failure = %v", err)
		}
	})
}

func TestGRL21RunbookCoverageAndPilot(t *testing.T) {
	s, _ := loadShipped(t)
	t.Run("shipped ledger has seven families and eight matching rows", func(t *testing.T) {
		if len(s.Families) != 7 || len(s.Runbooks) != 8 {
			t.Fatalf("families=%d runbooks=%d", len(s.Families), len(s.Runbooks))
		}
		if err := ValidateShippedLedger(s.Runbooks); err != nil {
			t.Fatal(err)
		}
	})
	t.Run("missing extra duplicate and changed", func(t *testing.T) {
		expected := append([]Runbook(nil), s.Runbooks...)
		for _, tc := range []struct {
			name string
			rows []Runbook
			want string
		}{
			{"missing", expected[:len(expected)-1], "missing"},
			{"extra", append(append([]Runbook(nil), expected...), Runbook{Runbook: "example-extra"}), "extra"},
			{"duplicate", append(append([]Runbook(nil), expected...), expected[0]), "duplicate"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := ValidateRunbookLedger(tc.rows, expected); err == nil || !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v", err)
				}
			})
		}
		changed := append([]Runbook(nil), expected...)
		changed[0].CatalogID = "changed"
		if err := ValidateShippedLedger(changed); err == nil || !strings.Contains(err.Error(), "ledger row differs") {
			t.Fatalf("changed ledger entry: %v", err)
		}
	})
}

func TestGRL21InstallationRunbookCatalog(t *testing.T) {
	local := Runbook{Runbook: "local-availability", CatalogID: "local-up", Alertnames: []string{"LocalAvailability"}, Profile: "example-rt-order-exec-latency"}
	for _, tc := range []struct {
		name string
		rows []Runbook
		want string
	}{
		{name: "empty catalog", rows: []Runbook{}},
		{name: "local mapping", rows: []Runbook{local}},
		{name: "duplicate", rows: []Runbook{local, local}, want: "duplicate runbook"},
		{name: "unknown profile", rows: []Runbook{{Runbook: "local", CatalogID: "local-up", Alertnames: []string{"LocalAvailability"}, Profile: "unknown"}}, want: "unknown profile"},
		{name: "disabled with no profile", rows: []Runbook{{Runbook: "local", CatalogID: "local-up", Alertnames: []string{"LocalAvailability"}, Disabled: "query_unverified"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mutate := func(s *Settings) { s.Runbooks = tc.rows }
			if tc.want == "" {
				loadShippedMutation(t, mutate)
				return
			}
			if err := loadShippedError(t, mutate); !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("error = %v, want %q", err, tc.want)
			}
		})
	}
}

func TestGRL26ProfileSubstitutionAtLoad(t *testing.T) {
	t.Run("dashboard uid from profile param", func(t *testing.T) {
		s, _ := loadShippedMutation(t, func(s *Settings) {
			f := s.Families["order-latency"]
			f.Items[0].Panel.Dashboard = "example-v2-svc-${profile.svc}"
			s.Families["order-latency"] = f
		})
		p := effectiveByName(t, s, "example-rt-order-exec-latency")
		if got := p.Items[0].Panel.Dashboard; got != "example-v2-svc-router" {
			t.Fatalf("expanded uid = %q", got)
		}
		if !uidRE.MatchString(p.Items[0].Panel.Dashboard) {
			t.Fatal("expanded uid failed validation")
		}
	})
	t.Run("one family template yields per profile registrations", func(t *testing.T) {
		_, registrations := loadShipped(t)
		texts := map[string]string{}
		for _, r := range registrations {
			if r.ID == "enrich.example-rt-order-exec-latency.q-latency" || r.ID == "enrich.example-gw-order-exec-latency.q-latency" {
				texts[r.ID] = r.Text
			}
		}
		if !strings.Contains(texts["enrich.example-rt-order-exec-latency.q-latency"], "example:rt_") || !strings.Contains(texts["enrich.example-gw-order-exec-latency.q-latency"], "example:gw_") {
			t.Fatalf("registrations = %#v", texts)
		}
		if !strings.Contains(texts["enrich.example-rt-order-exec-latency.q-latency"], "{{selector}}") {
			t.Fatal("runtime placeholder was touched by profile expansion")
		}
	})
	t.Run("unknown nested and wrong field references rejected", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func(*Settings)
			want   string
		}{
			{"unknown", func(s *Settings) { s.Profiles[0].Params["c"] = "${profile.other}" }, "params.c"},
			{"bad value", func(s *Settings) { s.Profiles[0].Params["c"] = "../router" }, "params.c"},
			{"wrong field", func(s *Settings) { s.Profiles[0].Match[0].Alertnames[0] = "${profile.c}" }, "alertnames"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := loadShippedError(t, tc.mutate); !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v, want %s", err, tc.want)
				}
			})
		}
	})
}

func TestGRL27ItemModel(t *testing.T) {
	t.Run("two kinds in one item", func(t *testing.T) {
		err := loadShippedError(t, func(s *Settings) {
			f := s.Families["order-latency"]
			f.Items[0].Query = f.Items[1].Query
			s.Families["order-latency"] = f
		})
		if !strings.Contains(err.Error(), "p-flow") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("zero kinds duplicate id bad reference and alias", func(t *testing.T) {
		for _, tc := range []struct {
			name   string
			mutate func(*Settings)
			want   string
		}{
			{"zero kinds", func(s *Settings) {
				f := s.Families["order-latency"]
				f.Items[0].Panel = nil
				s.Families["order-latency"] = f
			}, "p-flow"},
			{"duplicate id", func(s *Settings) {
				f := s.Families["order-latency"]
				f.Items[1].ID = "p-flow"
				s.Families["order-latency"] = f
			}, "duplicate"},
			{"bad explore", func(s *Settings) {
				f := s.Families["order-latency"]
				f.Items[4].Explore.From = "absent"
				s.Families["order-latency"] = f
			}, "explore.from"},
			{"bad compare", func(s *Settings) {
				f := s.Families["order-latency"]
				f.Items[7].Compare.Items[0] = "absent"
				s.Families["order-latency"] = f
			}, "compare.items"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				if err := loadShippedError(t, tc.mutate); !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v, want %s", err, tc.want)
				}
			})
		}
		t.Run("unknown datasource alias", func(t *testing.T) {
			opts := shippedLoadOptions()
			opts.Datasources = map[string]string{"other": "uid"}
			if _, err := LoadSettings(shippedYAML(t), opts); err == nil || !strings.Contains(err.Error(), "datasource") {
				t.Fatalf("error = %v", err)
			}
		})
	})
	// F-1001 (E-53, answer (b), P-85): a reference of a repeat.items entry
	// names an entry of repeat.items or, failing that, of items; on a
	// duplicate id the repeat.items entry wins.
	t.Run("repeat references resolve against repeat items then items", func(t *testing.T) {
		repeatQuery := Item{ID: "q-repeat", Query: &Query{Datasource: "vm", Kind: "metrics_range", Title: "repeat only",
			Template: "up{ {{selector}} }", Matchers: []string{"kubernetes_cluster_name"}}}
		for _, tc := range []struct {
			name  string
			items []Item
		}{
			{"explore to a full-list query", []Item{{ID: "x-full", Explore: &Explore{From: "q-latency"}}}},
			{"compare to a full-list query", []Item{{ID: "c-full", Compare: &Compare{Offset: Duration(24 * time.Hour), Items: []string{"q-latency"}}}}},
			{"explore to a repeat-only query", []Item{repeatQuery, {ID: "x-repeat", Explore: &Explore{From: "q-repeat"}}}},
			{"compare to a repeat-only query", []Item{repeatQuery, {ID: "c-repeat", Compare: &Compare{Offset: Duration(24 * time.Hour), Items: []string{"q-repeat"}}}}},
		} {
			t.Run(tc.name, func(t *testing.T) {
				loadShippedMutation(t, func(s *Settings) {
					f := s.Families["order-latency"]
					f.Repeat.Items = append(append([]Item(nil), f.Repeat.Items...), tc.items...)
					s.Families["order-latency"] = f
				})
			})
		}
		for _, tc := range []struct {
			name  string
			items []Item
			want  string
		}{
			{"absent explore", []Item{{ID: "x-absent", Explore: &Explore{From: "absent"}}}, "repeat.items: x-absent.explore.from"},
			{"absent compare", []Item{{ID: "c-absent", Compare: &Compare{Offset: Duration(24 * time.Hour), Items: []string{"absent"}}}}, "repeat.items: c-absent.compare.items"},
			{"repeat entry wins on a duplicate id", []Item{{ID: "q-latency", Link: &Link{Dashboard: "example-v2-logs"}}, {ID: "x-dup", Explore: &Explore{From: "q-latency"}}}, "repeat.items: x-dup.explore.from"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				err := loadShippedError(t, func(s *Settings) {
					f := s.Families["order-latency"]
					f.Repeat.Items = append(append([]Item(nil), f.Repeat.Items...), tc.items...)
					s.Families["order-latency"] = f
				})
				if !strings.Contains(err.Error(), tc.want) {
					t.Fatalf("error = %v, want %s", err, tc.want)
				}
			})
		}
	})
	t.Run("all six item kinds valid in shipped settings", func(t *testing.T) {
		s, _ := loadShipped(t)
		counts := map[string]int{}
		for _, p := range s.Effective {
			for _, item := range p.Items {
				for kind, present := range map[string]bool{"panel": item.Panel != nil, "query": item.Query != nil, "active_alerts": item.ActiveAlerts != nil, "explore": item.Explore != nil, "link": item.Link != nil, "compare": item.Compare != nil} {
					if present {
						counts[kind]++
					}
				}
			}
		}
		for _, kind := range []string{"panel", "query", "active_alerts", "explore", "link", "compare"} {
			if counts[kind] == 0 {
				t.Fatalf("kind %s has no shipped coverage: %#v", kind, counts)
			}
		}
	})
}

func TestGRL29SettingsRanges(t *testing.T) {
	t.Run("too many slices", func(t *testing.T) {
		err := loadShippedError(t, func(s *Settings) { s.Defaults.Repeat.MaxSlices = 19 })
		if !strings.Contains(err.Error(), "defaults.repeat.max_slices") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("unknown on closed", func(t *testing.T) {
		err := loadShippedError(t, func(s *Settings) { s.Defaults.Repeat.OnClosed = "drop" })
		if !strings.Contains(err.Error(), "defaults.repeat.on_closed") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("effective family override uses same ranges", func(t *testing.T) {
		err := loadShippedError(t, func(s *Settings) {
			value := 31
			f := s.Families["order-latency"]
			f.Limits = &LimitsPatch{MaxRendersTotal: &value}
			s.Families["order-latency"] = f
		})
		if !strings.Contains(err.Error(), "max_renders_total") {
			t.Fatalf("error = %v", err)
		}
	})
	t.Run("inclusive minimum and maximum for every range", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			set  func(*Defaults, bool)
		}{
			{"window.before", func(d *Defaults, max bool) { d.Window.Before = durationChoice(5*time.Minute, 6*time.Hour, max) }},
			{"window.after", func(d *Defaults, max bool) { d.Window.After = durationChoice(0, time.Hour, max) }},
			{"window.after_cap", func(d *Defaults, max bool) { d.Window.AfterCap = durationChoice(0, time.Hour, max) }},
			{"window.max", func(d *Defaults, max bool) { d.Window.Max = durationChoice(time.Hour, 7*24*time.Hour, max) }},
			{"repeat.min_interval", func(d *Defaults, max bool) { d.Repeat.MinInterval = durationChoice(5*time.Minute, 24*time.Hour, max) }},
			{"repeat.first_firing_max_age", func(d *Defaults, max bool) {
				d.Repeat.FirstFiringMaxAge = durationChoice(5*time.Minute, 24*time.Hour, max)
			}},
			{"limits.run_timeout", func(d *Defaults, max bool) { d.Limits.RunTimeout = durationChoice(30*time.Second, 15*time.Minute, max) }},
			{"limits.comment_timeout", func(d *Defaults, max bool) {
				d.Limits.CommentTimeout = durationChoice(30*time.Second, 10*time.Minute, max)
			}},
			{"repeat.max_slices", func(d *Defaults, max bool) { d.Repeat.MaxSlices = intChoice(0, 18, max) }},
			{"limits.max_renders", func(d *Defaults, max bool) { d.Limits.MaxRenders = intChoice(0, 12, max) }},
			{"limits.max_renders_total", func(d *Defaults, max bool) { d.Limits.MaxRendersTotal = intChoice(0, 30, max) }},
			{"limits.max_items", func(d *Defaults, max bool) { d.Limits.MaxItems = intChoice(1, 30, max) }},
			{"limits.max_comment_bytes", func(d *Defaults, max bool) { d.Limits.MaxCommentBytes = intChoice(1024, 16384, max) }},
			{"limits.max_series", func(d *Defaults, max bool) { d.Limits.MaxSeries = intChoice(1, 50, max) }},
			{"limits.max_log_lines", func(d *Defaults, max bool) { d.Limits.MaxLogLines = intChoice(0, 200, max) }},
			{"limits.max_alerts", func(d *Defaults, max bool) { d.Limits.MaxAlerts = intChoice(1, 100, max) }},
		} {
			for _, max := range []bool{false, true} {
				t.Run(tc.name+map[bool]string{false: "/min", true: "/max"}[max], func(t *testing.T) {
					loadShippedMutation(t, func(s *Settings) { tc.set(&s.Defaults, max) })
				})
			}
		}
	})
	t.Run("compare offset boundaries", func(t *testing.T) {
		for _, offset := range []time.Duration{time.Hour, 7 * 24 * time.Hour} {
			loadShippedMutation(t, func(s *Settings) {
				f := s.Families["order-latency"]
				f.Items[7].Compare.Offset = Duration(offset)
				s.Families["order-latency"] = f
			})
		}
	})
	t.Run("absent members take documented defaults", func(t *testing.T) {
		var doc map[string]any
		if err := yaml.Unmarshal(shippedYAML(t), &doc); err != nil {
			t.Fatal(err)
		}
		doc["defaults"] = map[string]any{"window": map[string]any{}, "repeat": map[string]any{}, "limits": map[string]any{}}
		raw, _ := yaml.Marshal(doc)
		s, err := LoadSettings(raw, shippedLoadOptions())
		if err != nil {
			t.Fatal(err)
		}
		d := defaultSettings().Defaults
		if !reflect.DeepEqual(s.Defaults, d) {
			t.Fatalf("defaults = %#v, want %#v", s.Defaults, d)
		}
	})
}

func durationChoice(min, max time.Duration, chooseMax bool) Duration {
	if chooseMax {
		return Duration(max)
	}
	return Duration(min)
}

func intChoice(min, max int, chooseMax bool) int {
	if chooseMax {
		return max
	}
	return min
}
