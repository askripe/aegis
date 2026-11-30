package grafanalib

import (
	"errors"
	"fmt"

	"gopkg.in/yaml.v3"
)

// SettingsValidatorFunc is the shape of a domain settings validator as the
// generic definition loader consumes it (assignable to its named type, so this
// pure package needs no dependency on it).
type SettingsValidatorFunc func(settings any) error

// EnrichSettingsValidator returns the domain settings validator of the enrich
// process type (ENR-23, GRL-17, ENR-29): it applies the full LoadSettings
// semantics to the already schema-validated normalized document — the
// cross-reference, alias, cap, URL, ledger and template-grammar checks, the
// GRL-26 ${profile.<name>} expansion with the GRL-15 dashboard-uid check after
// it, and the GRL-29 duration ranges — and then rewrites the document in place
// into the engine-facing expanded form: materialized defaults and
// render_wait_max (ENR-17) and, per profile, the fully expanded effective item
// lists. A rejection disables enrich naming the field path.
func EnrichSettingsValidator(opts LoadOptions) SettingsValidatorFunc {
	return func(settings any) error {
		loaded, err := LoadDocumentSettings(settings, opts)
		if err != nil {
			return err
		}
		return ExpandEngineSettings(settings, loaded)
	}
}

// LoadDocumentSettings runs the LoadSettings semantics over a normalized
// settings document (the shape the generic loader produces after its JSON
// Schema check). The document is never read from or written to disk here.
func LoadDocumentSettings(settings any, opts LoadOptions) (*Settings, error) {
	if settings == nil {
		return nil, errors.New("settings: empty document")
	}
	if len(opts.AdditionalDatasources) != 0 {
		union := make(map[string]string, len(opts.Datasources)+len(opts.AdditionalDatasources))
		for alias, uid := range opts.Datasources {
			union[alias] = uid
		}
		for alias, uid := range opts.AdditionalDatasources {
			if _, base := union[alias]; base {
				return nil, fmt.Errorf("settings: additional datasource %s overrides a configured alias", alias)
			}
			union[alias] = uid
		}
		opts.Datasources = union
	}
	raw, err := yaml.Marshal(settings)
	if err != nil {
		return nil, fmt.Errorf("settings: document is not representable: %w", err)
	}
	return LoadSettings(raw, opts)
}

// ExpandEngineSettings rewrites the normalized document in place so the CEL
// engine sees the expanded settings (GRL-26): the materialized defaults and
// render_wait_max, and per profile the effective item lists with every
// ${profile.<name>} reference already substituted, so the raw family fallbacks
// with unexpanded references are never read.
func ExpandEngineSettings(settings any, loaded *Settings) error {
	if loaded == nil {
		return errors.New("settings: no loaded expansion")
	}
	document, ok := settings.(map[string]any)
	if !ok {
		return errors.New("settings: top level is not a mapping")
	}
	document["defaults"] = defaultsDocument(loaded.Defaults)
	document["render_wait_max"] = loaded.RenderWaitMax.String()
	profiles, ok := document["profiles"].([]any)
	if !ok {
		return errors.New("profiles: not a list")
	}
	effective := make(map[string]EffectiveProfile, len(loaded.Effective))
	for _, profile := range loaded.Effective {
		effective[profile.Name] = profile
	}
	for index, raw := range profiles {
		profile, ok := raw.(map[string]any)
		if !ok {
			return fmt.Errorf("profiles.%d: not a mapping", index)
		}
		name, _ := profile["name"].(string)
		expanded, ok := effective[name]
		if !ok {
			return fmt.Errorf("profiles.%s: no expanded form", name)
		}
		profile["items"] = itemsDocument(expanded.Items)
		repeat, _ := profile["repeat"].(map[string]any)
		if repeat == nil {
			repeat = map[string]any{}
			profile["repeat"] = repeat
		}
		repeat["items"] = itemsDocument(expanded.Repeat.Items)
	}
	return nil
}

func defaultsDocument(defaults Defaults) map[string]any {
	return map[string]any{
		"window": map[string]any{
			"before": defaults.Window.Before.String(), "after": defaults.Window.After.String(),
			"after_cap": defaults.Window.AfterCap.String(), "max": defaults.Window.Max.String(),
		},
		"repeat": map[string]any{
			"min_interval": defaults.Repeat.MinInterval.String(), "max_slices": defaults.Repeat.MaxSlices,
			"on_closed": defaults.Repeat.OnClosed, "first_firing_max_age": defaults.Repeat.FirstFiringMaxAge.String(),
		},
		"limits": map[string]any{
			"run_timeout": defaults.Limits.RunTimeout.String(), "comment_timeout": defaults.Limits.CommentTimeout.String(),
			"max_renders": defaults.Limits.MaxRenders, "max_renders_total": defaults.Limits.MaxRendersTotal,
			"max_items": defaults.Limits.MaxItems, "max_comment_bytes": defaults.Limits.MaxCommentBytes,
			"max_series": defaults.Limits.MaxSeries, "max_log_lines": defaults.Limits.MaxLogLines,
			"max_alerts": defaults.Limits.MaxAlerts,
		},
	}
}

// itemsDocument renders effective items in the document grammar the process
// CEL reads (the YAML and JSON member names of Item are identical).
func itemsDocument(items []Item) []any {
	out := make([]any, 0, len(items))
	for _, item := range items {
		entry := map[string]any{"id": item.ID}
		if item.Window != "" {
			entry["window"] = item.Window
		}
		if item.Panel != nil {
			panel := map[string]any{"dashboard": item.Panel.Dashboard}
			if item.Panel.PanelID != nil {
				panel["panel_id"] = *item.Panel.PanelID
			}
			if item.Panel.Title != nil {
				panel["title"] = *item.Panel.Title
			}
			entry["panel"] = panel
		}
		if item.Query != nil {
			query := map[string]any{
				"datasource": item.Query.Datasource, "kind": item.Query.Kind,
				"template": item.Query.Template, "title": item.Query.Title,
			}
			matchers := make([]any, 0, len(item.Query.Matchers))
			for _, matcher := range item.Query.Matchers {
				matchers = append(matchers, matcher)
			}
			query["matchers"] = matchers
			if item.Query.Params != nil {
				params := make(map[string]any, len(item.Query.Params))
				for name, value := range item.Query.Params {
					params[name] = value
				}
				query["params"] = params
			}
			entry["query"] = query
		}
		if item.ActiveAlerts != nil {
			active := map[string]any{}
			if item.ActiveAlerts.FilterLabels != nil {
				labels := make([]any, 0, len(item.ActiveAlerts.FilterLabels))
				for _, label := range item.ActiveAlerts.FilterLabels {
					labels = append(labels, label)
				}
				active["filter_labels"] = labels
			}
			entry["active_alerts"] = active
		}
		if item.Explore != nil {
			entry["explore"] = map[string]any{"from": item.Explore.From}
		}
		if item.Link != nil {
			entry["link"] = map[string]any{"dashboard": item.Link.Dashboard}
		}
		if item.Compare != nil {
			refs := make([]any, 0, len(item.Compare.Items))
			for _, ref := range item.Compare.Items {
				refs = append(refs, ref)
			}
			entry["compare"] = map[string]any{"offset": item.Compare.Offset.String(), "items": refs}
		}
		out = append(out, entry)
	}
	return out
}
