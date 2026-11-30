// Package variables validates the variables modules of the owner's answers
// E-35/E-36 (F-293, F-295) and E-40: a module is filled by an editor or written
// by hand, and it is checked for validity when it is loaded (Validate) and for
// live validity against Grafana, which answers something for every dashboard
// panel and query, at worst an error text (Check).
package variables

import (
	"fmt"
	"regexp"
	"sort"
	"strings"

	"github.com/askripe/aegis/internal/effectors/primitive"
	"github.com/askripe/aegis/internal/grafanalib"
)

var aliasRE = regexp.MustCompile(`^[a-z][a-z0-9_]{0,19}$`)

// Options carries the datasource aliases configured for the Grafana effectors
// (grafana.datasources.<alias>.uid).
type Options struct {
	Datasources map[string]string
}

// Validate checks the known sections of one module: datasources, windows,
// gates, explore and dashboards. Unknown sections and extra members of an
// entry are kept as data. Every error names the module and the entry.
func Validate(module string, values map[string]any, opts Options) error {
	fail := func(format string, args ...any) error {
		return fmt.Errorf("variables %s: "+format, append([]any{module}, args...)...)
	}
	datasources, err := section(values, "datasources")
	if err != nil {
		return fail("%v", err)
	}
	for _, alias := range sortedKeys(datasources) {
		if !aliasRE.MatchString(alias) {
			return fail("datasources.%s: alias must match [a-z][a-z0-9_]{0,19}", alias)
		}
		switch target := datasources[alias].(type) {
		case string:
			if _, local := datasources[target]; !local && !configured(opts, target) {
				return fail("datasources.%s: names unknown datasource alias %q", alias, target)
			}
		case map[string]any:
			if uid := nonEmpty(target["uid"]); uid != "" {
				// An additional datasource alias is declared by imports and passed through EFC-15
				// registration. Configured aliases are validated on their own path.
				if !primitive.ValidUID(uid) {
					return fail("datasources.%s: invalid uid %q", alias, uid)
				}
				if configured(opts, alias) {
					return fail("datasources.%s: an additional datasource must not override a configured alias", alias)
				}
				continue
			}
			if !configured(opts, alias) {
				return fail("datasources.%s: alias is not configured in grafana.datasources", alias)
			}
		default:
			return fail("datasources.%s: must be an alias name or a map", alias)
		}
	}
	windows, err := section(values, "windows")
	if err != nil {
		return fail("%v", err)
	}
	for _, name := range sortedKeys(windows) {
		window, ok := windows[name].(map[string]any)
		if !ok || nonEmpty(window["from"]) == "" || nonEmpty(window["to"]) == "" {
			return fail("windows.%s: must be {from, to}", name)
		}
	}
	gates, err := section(values, "gates")
	if err != nil {
		return fail("%v", err)
	}
	for _, alias := range sortedKeys(gates) {
		if _, ok := datasources[alias]; !ok {
			return fail("gates.%s: no such datasource alias", alias)
		}
		if gates[alias] != primitive.DatasourceGateName(alias) {
			return fail("gates.%s: must be %s (PRIM-20, F-295)", alias, primitive.DatasourceGateName(alias))
		}
	}
	explore, err := section(values, "explore")
	if err != nil {
		return fail("%v", err)
	}
	for _, name := range sortedKeys(explore) {
		entry, ok := explore[name].(map[string]any)
		if !ok {
			return fail("explore.%s: must be a map", name)
		}
		if nonEmpty(entry["title"]) == "" {
			return fail("explore.%s: title is required", name)
		}
		alias := nonEmpty(entry["datasource"])
		if _, ok := datasources[alias]; !ok {
			return fail("explore.%s: datasource %q is not in datasources", name, alias)
		}
		if window := nonEmpty(entry["window"]); window != "" {
			if _, ok := windows[window]; !ok {
				return fail("explore.%s: window %q is not in windows", name, window)
			}
		}
		matchers, ok := stringList(entry["matchers"])
		if !ok {
			return fail("explore.%s: matchers must be a list of label names", name)
		}
		template := nonEmpty(entry["template"])
		if template == "" {
			return fail("explore.%s: template is required", name)
		}
		if err := grafanalib.ValidateQueryTemplate(template, matchers, nil); err != nil {
			return fail("explore.%s: template: %v", name, err)
		}
	}
	dashboards, err := section(values, "dashboards")
	if err != nil {
		return fail("%v", err)
	}
	for _, name := range sortedKeys(dashboards) {
		dashboard, ok := dashboards[name].(map[string]any)
		if !ok {
			return fail("dashboards.%s: must be a map", name)
		}
		uid, title, path := nonEmpty(dashboard["uid"]), nonEmpty(dashboard["title"]), nonEmpty(dashboard["path"])
		if !primitive.ValidUID(uid) {
			return fail("dashboards.%s: invalid uid %q", name, uid)
		}
		if title == "" || path == "" || (path != title && !strings.HasSuffix(path, "/"+title)) {
			return fail("dashboards.%s: uid, title and path are required and path must end with the title", name)
		}
		if window := nonEmpty(dashboard["window"]); window != "" {
			if _, ok := windows[window]; !ok {
				return fail("dashboards.%s: window %q is not in windows", name, window)
			}
		}
		vars, err := section(dashboard, "vars")
		if err != nil {
			return fail("dashboards.%s: %v", name, err)
		}
		for _, variable := range sortedKeys(vars) {
			if _, isString := vars[variable].(string); !isString {
				if _, isList := stringList(vars[variable]); !isList {
					return fail("dashboards.%s.vars.%s: must be a string or a list of strings", name, variable)
				}
			}
		}
		panels, err := section(dashboard, "panels")
		if err != nil {
			return fail("dashboards.%s: %v", name, err)
		}
		seen := map[int64]string{}
		for _, panelName := range sortedKeys(panels) {
			panel, ok := panels[panelName].(map[string]any)
			id, idOK := intValue(panel["panel_id"])
			if !ok || !idOK || id <= 0 || nonEmpty(panel["title"]) == "" {
				return fail("dashboards.%s.panels.%s: panel_id (positive integer) and title are required", name, panelName)
			}
			if other, dup := seen[id]; dup {
				return fail("dashboards.%s.panels.%s: panel_id %d is also %s", name, panelName, id, other)
			}
			seen[id] = panelName
		}
	}
	return nil
}

func configured(opts Options, alias string) bool {
	_, ok := opts.Datasources[alias]
	return ok
}

func section(values map[string]any, name string) (map[string]any, error) {
	raw, present := values[name]
	if !present {
		return map[string]any{}, nil
	}
	mapping, ok := raw.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%s must be a map", name)
	}
	return mapping, nil
}

func sortedKeys(m map[string]any) []string {
	keys := make([]string, 0, len(m))
	for key := range m {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	return keys
}

func nonEmpty(value any) string {
	text, _ := value.(string)
	return strings.TrimSpace(text)
}

func stringList(value any) ([]string, bool) {
	raw, ok := value.([]any)
	if !ok {
		return nil, false
	}
	out := make([]string, 0, len(raw))
	for _, item := range raw {
		text, ok := item.(string)
		if !ok || text == "" {
			return nil, false
		}
		out = append(out, text)
	}
	return out, true
}

func intValue(value any) (int64, bool) {
	switch v := value.(type) {
	case int:
		return int64(v), true
	case int64:
		return v, true
	case float64:
		if v == float64(int64(v)) {
			return int64(v), true
		}
	}
	return 0, false
}

// Additional returns the additional datasources the modules declare (owner
// answer E-41): datasources.<alias> given as a map with a uid. A base alias
// is given without a uid and is not returned.
func Additional(modules map[string]map[string]any) map[string]string {
	out := map[string]string{}
	for _, values := range modules {
		datasources, _ := section(values, "datasources")
		for alias, raw := range datasources {
			entry, ok := raw.(map[string]any)
			if !ok {
				continue
			}
			if uid := nonEmpty(entry["uid"]); uid != "" {
				out[alias] = uid
			}
		}
	}
	return out
}
