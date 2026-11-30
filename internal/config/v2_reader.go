package config

import (
	"fmt"
	"os"
	"sort"
	"strings"

	"gopkg.in/yaml.v3"
)

// readV2Document applies the same value-safe YAML and duplicate checks as the
// v1 loader. Unknown keys remain ignored unless YAML itself is malformed.
func readV2Document(path string) (*yaml.Node, error) {
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, fmt.Errorf("config: read %s: %w", path, err)
	}
	var doc yaml.Node
	if err := yaml.Unmarshal(raw, &doc); err != nil {
		return nil, fmt.Errorf("%w: %s is not a YAML document", ErrInvalid, path)
	}
	var root *yaml.Node
	if len(doc.Content) > 0 {
		root = resolve(doc.Content[0])
		if root.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%w: %s is not a YAML mapping of the aegis.yaml form", ErrInvalid, path)
		}
	}
	var probe any
	if hasAliasCycle(root, make(map[*yaml.Node]bool)) {
		return nil, fmt.Errorf("%w: %s contains a YAML alias cycle", ErrInvalid, path)
	}
	if key := duplicateKey(root, nil); key != "" {
		if safeV2DuplicateKey(key) {
			return nil, fmt.Errorf("%w: %s is given more than once", ErrInvalid, key)
		}
		// Dynamic and unknown mapping names are configuration data, not a safe
		// contract identifier. Do not echo them into errors or structured logs.
		return nil, fmt.Errorf("%w: duplicate mapping key in an unknown or dynamic section", ErrInvalid)
	}
	if err := yaml.Unmarshal(raw, &probe); err != nil {
		return nil, fmt.Errorf("%w: %s is not a YAML document of the aegis.yaml form", ErrInvalid, path)
	}
	return root, nil
}

func safeV2DuplicateKey(key string) bool {
	// Only literal required contract paths (plus the root sections needed to
	// diagnose a repeated mapping) are safe to reproduce verbatim.
	switch key {
	case "nats", "http", "admin", "procedures", "youtrack", "effector", "grafana",
		"nats.url", "nats.user", "nats.stream", "nats.kv_bucket", "nats.records_bucket",
		"admin.listen", "http.listen", "procedures.dir", "effector.target",
		"youtrack.base_url", "grafana.base_url", "grafana.org_id",
		"telemetry.traces.endpoint":
		return true
	default:
		return false
	}
}

func keyAt(parts ...string) string { return strings.Join(parts, ".") }

// hasAliasCycle rejects recursive aliases before map traversal can recurse
// indefinitely. Shared acyclic aliases are revisited only along separate paths.
func hasAliasCycle(n *yaml.Node, stack map[*yaml.Node]bool) bool {
	if n == nil {
		return false
	}
	aliases := make(map[*yaml.Node]bool)
	for n.Kind == yaml.AliasNode && n.Alias != nil {
		if aliases[n] {
			return true
		}
		aliases[n] = true
		n = n.Alias
	}
	if stack[n] {
		return true
	}
	stack[n] = true
	defer delete(stack, n)
	switch n.Kind {
	case yaml.MappingNode, yaml.SequenceNode:
		for _, item := range n.Content {
			if hasAliasCycle(item, stack) {
				return true
			}
		}
	}
	return false
}

// duplicateKey finds a repeated scalar mapping key before yaml.Unmarshal's
// generic duplicate error can hide its location. Merge keys are not duplicates.
func duplicateKey(n *yaml.Node, path []string) string {
	return duplicateKeySeen(n, path, make(map[*yaml.Node]bool))
}

func duplicateKeySeen(n *yaml.Node, path []string, visited map[*yaml.Node]bool) string {
	if n == nil {
		return ""
	}
	n = resolve(n)
	if visited[n] {
		return ""
	}
	visited[n] = true
	switch n.Kind {
	case yaml.MappingNode:
		seen := make(map[string]bool)
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := resolve(n.Content[i])
			if k.Kind == yaml.ScalarNode && !isMerge(k) {
				if seen[k.Value] {
					return keyAt(append(path, k.Value)...)
				}
				seen[k.Value] = true
			}
			childPath := path
			if k.Kind == yaml.ScalarNode && !isMerge(k) {
				childPath = append(append([]string{}, path...), k.Value)
			}
			if key := duplicateKeySeen(n.Content[i+1], childPath, visited); key != "" {
				return key
			}
		}
	case yaml.SequenceNode:
		for _, item := range n.Content {
			if key := duplicateKeySeen(item, path, visited); key != "" {
				return key
			}
		}
	}
	return ""
}

// scalarAt returns present=false for an absent or null value. Empty scalar
// values remain present so required and optional validation can distinguish
// them from an omitted key.
func scalarAt(root *yaml.Node, parts ...string) (value string, present bool, err error) {
	if root == nil || len(parts) == 0 {
		return "", false, nil
	}
	n := root
	for i, part := range parts {
		if n.Kind != yaml.MappingNode {
			return "", false, fmt.Errorf("%w: %s is not a mapping", ErrInvalid, keyAt(parts[:i]...))
		}
		var twice bool
		n, twice = child(n, part)
		if twice {
			return "", false, fmt.Errorf("%w: %s is given more than once", ErrInvalid, keyAt(parts[:i+1]...))
		}
		if n == nil || isNull(n) {
			return "", false, nil
		}
	}
	if n.Kind != yaml.ScalarNode {
		return "", false, fmt.Errorf("%w: %s is not a scalar", ErrInvalid, keyAt(parts...))
	}
	return n.Value, true, nil
}

func mappingAt(root *yaml.Node, parts ...string) (*yaml.Node, error) {
	if root == nil {
		return nil, nil
	}
	n := root
	for i, part := range parts {
		if n.Kind != yaml.MappingNode {
			return nil, fmt.Errorf("%w: %s is not a mapping", ErrInvalid, keyAt(parts[:i]...))
		}
		var twice bool
		n, twice = child(n, part)
		if twice {
			return nil, fmt.Errorf("%w: %s is given more than once", ErrInvalid, keyAt(parts[:i+1]...))
		}
		if n == nil || isNull(n) {
			return nil, nil
		}
	}
	if n.Kind != yaml.MappingNode {
		return nil, fmt.Errorf("%w: %s is not a mapping", ErrInvalid, keyAt(parts...))
	}
	return n, nil
}

// mapNames returns direct and merged mapping names in deterministic order.
// child still applies direct-key and earlier-merge precedence for every value.
func mapNames(m *yaml.Node) []string {
	if m == nil {
		return nil
	}
	seen := make(map[string]bool)
	visited := make(map[*yaml.Node]bool)
	var visit func(*yaml.Node)
	visit = func(n *yaml.Node) {
		if n == nil || n.Kind != yaml.MappingNode || visited[n] {
			return
		}
		visited[n] = true
		for i := 0; i+1 < len(n.Content); i += 2 {
			k := resolve(n.Content[i])
			if k.Kind != yaml.ScalarNode {
				continue
			}
			if isMerge(k) {
				mg := resolve(n.Content[i+1])
				switch mg.Kind {
				case yaml.MappingNode:
					visit(mg)
				case yaml.SequenceNode:
					for _, item := range mg.Content {
						visit(resolve(item))
					}
				}
				continue
			}
			seen[k.Value] = true
		}
	}
	visit(m)
	names := make([]string, 0, len(seen))
	for name := range seen {
		names = append(names, name)
	}
	sort.Strings(names)
	return names
}

func sequenceAt(root *yaml.Node, parts ...string) ([]string, bool, error) {
	if root == nil {
		return nil, false, nil
	}
	n := root
	for i, part := range parts {
		if n.Kind != yaml.MappingNode {
			return nil, false, fmt.Errorf("%w: %s is not a mapping", ErrInvalid, keyAt(parts[:i]...))
		}
		var twice bool
		n, twice = child(n, part)
		if twice {
			return nil, false, fmt.Errorf("%w: %s is given more than once", ErrInvalid, keyAt(parts[:i+1]...))
		}
		if n == nil || isNull(n) {
			return nil, false, nil
		}
	}
	if n.Kind != yaml.SequenceNode {
		return nil, false, fmt.Errorf("%w: %s is not a list", ErrInvalid, keyAt(parts...))
	}
	values := make([]string, 0, len(n.Content))
	for _, item := range n.Content {
		item = resolve(item)
		if item.Kind != yaml.ScalarNode || isNull(item) {
			return nil, false, fmt.Errorf("%w: %s contains a non-scalar value", ErrInvalid, keyAt(parts...))
		}
		values = append(values, item.Value)
	}
	return values, true, nil
}
