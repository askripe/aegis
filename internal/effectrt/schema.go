package effectrt

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"regexp"
	"sort"
	"strings"
)

// Schema is one parsed JSON Schema document. The validator implements the
// assertion vocabulary used by process settings and callable args/results,
// including local references and boolean schemas, without network resolution.
type Schema struct {
	doc any
}

// ParseSchema parses exactly one JSON value and validates its schema shape.
func ParseSchema(data []byte) (*Schema, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var doc any
	if err := decoder.Decode(&doc); err != nil {
		return nil, fmt.Errorf("JSON Schema: %w", err)
	}
	if decoder.More() {
		return nil, errors.New("JSON Schema: multiple JSON values")
	}
	var trailing any
	if err := decoder.Decode(&trailing); err != io.EOF {
		if err == nil {
			return nil, errors.New("JSON Schema: multiple JSON values")
		}
		return nil, fmt.Errorf("JSON Schema: trailing JSON: %w", err)
	}
	normalized, err := normalize(doc)
	if err != nil {
		return nil, fmt.Errorf("JSON Schema: %w", err)
	}
	s := &Schema{doc: normalized}
	if err := s.checkShape(normalized, "$", 0); err != nil {
		return nil, fmt.Errorf("JSON Schema: %w", err)
	}
	return s, nil
}

func (s *Schema) checkShape(node any, path string, depth int) error {
	if depth > 128 {
		return errors.New("schema nesting exceeds 128 levels")
	}
	if _, ok := node.(bool); ok {
		return nil
	}
	m, ok := node.(map[string]any)
	if !ok {
		return fmt.Errorf("%s is not a schema object or boolean", path)
	}
	if ref, present := m["$ref"]; present {
		text, ok := ref.(string)
		if !ok || !strings.HasPrefix(text, "#/") {
			return fmt.Errorf("%s.$ref is not a local JSON Pointer", path)
		}
		if _, err := s.resolve(text); err != nil {
			return fmt.Errorf("%s.$ref: %w", path, err)
		}
	}
	if typ, present := m["type"]; present {
		switch value := typ.(type) {
		case string:
			if !schemaType(value) {
				return fmt.Errorf("%s.type %q is unknown", path, value)
			}
		case []any:
			if len(value) == 0 {
				return fmt.Errorf("%s.type is empty", path)
			}
			for _, entry := range value {
				name, ok := entry.(string)
				if !ok || !schemaType(name) {
					return fmt.Errorf("%s.type contains an unknown name", path)
				}
			}
		default:
			return fmt.Errorf("%s.type is not a string or list", path)
		}
	}
	for _, keyword := range []string{"properties", "patternProperties", "$defs", "definitions"} {
		if value, present := m[keyword]; present {
			children, ok := value.(map[string]any)
			if !ok {
				return fmt.Errorf("%s.%s is not an object", path, keyword)
			}
			for _, name := range sortedKeys(children) {
				child := children[name]
				if keyword == "patternProperties" {
					if _, err := regexp.Compile(name); err != nil {
						return fmt.Errorf("%s.%s pattern is invalid: %w", path, keyword, err)
					}
				}
				if err := s.checkShape(child, path+"."+keyword+"."+name, depth+1); err != nil {
					return err
				}
			}
		}
	}
	for _, keyword := range []string{"additionalProperties", "items", "contains", "not"} {
		if child, present := m[keyword]; present {
			if err := s.checkShape(child, path+"."+keyword, depth+1); err != nil {
				return err
			}
		}
	}
	for _, keyword := range []string{"allOf", "anyOf", "oneOf", "prefixItems"} {
		if value, present := m[keyword]; present {
			children, ok := value.([]any)
			if !ok || (keyword != "prefixItems" && len(children) == 0) {
				return fmt.Errorf("%s.%s is not a schema list", path, keyword)
			}
			for i, child := range children {
				if err := s.checkShape(child, fmt.Sprintf("%s.%s.%d", path, keyword, i), depth+1); err != nil {
					return err
				}
			}
		}
	}
	if required, present := m["required"]; present {
		list, ok := required.([]any)
		if !ok {
			return fmt.Errorf("%s.required is not a list", path)
		}
		seen := map[string]bool{}
		for _, entry := range list {
			name, ok := entry.(string)
			if !ok || seen[name] {
				return fmt.Errorf("%s.required contains an invalid or duplicate name", path)
			}
			seen[name] = true
		}
	}
	return nil
}

func schemaType(name string) bool {
	switch name {
	case "null", "boolean", "object", "array", "number", "integer", "string":
		return true
	}
	return false
}

func (s *Schema) resolve(ref string) (any, error) {
	current := s.doc
	for _, part := range strings.Split(strings.TrimPrefix(ref, "#/"), "/") {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		switch node := current.(type) {
		case map[string]any:
			value, ok := node[part]
			if !ok {
				return nil, fmt.Errorf("unresolved reference %s", ref)
			}
			current = value
		case []any:
			var index int
			if _, err := fmt.Sscan(part, &index); err != nil || index < 0 || index >= len(node) {
				return nil, fmt.Errorf("unresolved reference %s", ref)
			}
			current = node[index]
		default:
			return nil, fmt.Errorf("unresolved reference %s", ref)
		}
	}
	return current, nil
}

// Validate checks value and returns an error naming the first failing path.
func (s *Schema) Validate(value any) error {
	if s == nil {
		return errors.New("no schema declared")
	}
	normalized, err := normalize(value)
	if err != nil {
		return err
	}
	return s.validate(s.doc, normalized, "$", 0)
}

func (s *Schema) validate(schema, value any, path string, depth int) error {
	if depth > 128 {
		return errors.New("schema evaluation exceeds 128 levels")
	}
	if allowed, ok := schema.(bool); ok {
		if allowed {
			return nil
		}
		return fmt.Errorf("%s is rejected by false schema", path)
	}
	m, ok := schema.(map[string]any)
	if !ok {
		return errors.New("invalid schema node")
	}
	if ref, present := m["$ref"].(string); present {
		resolved, err := s.resolve(ref)
		if err != nil {
			return err
		}
		if err := s.validate(resolved, value, path, depth+1); err != nil {
			return err
		}
	}
	if typ, present := m["type"]; present && !matchesSchemaType(typ, value) {
		return fmt.Errorf("%s has type %s, want %v", path, valueType(value), typ)
	}
	if constant, present := m["const"]; present && !jsonEqual(constant, value) {
		return fmt.Errorf("%s does not equal const", path)
	}
	if choices, present := m["enum"].([]any); present {
		found := false
		for _, choice := range choices {
			found = found || jsonEqual(choice, value)
		}
		if !found {
			return fmt.Errorf("%s is not in enum", path)
		}
	}
	for _, keyword := range []string{"allOf", "anyOf", "oneOf"} {
		children, present := m[keyword].([]any)
		if !present {
			continue
		}
		matches := 0
		var first error
		for _, child := range children {
			if err := s.validate(child, value, path, depth+1); err == nil {
				matches++
			} else if first == nil {
				first = err
			}
		}
		switch keyword {
		case "allOf":
			if matches != len(children) {
				return fmt.Errorf("%s fails allOf: %w", path, first)
			}
		case "anyOf":
			if matches == 0 {
				return fmt.Errorf("%s fails anyOf: %w", path, first)
			}
		case "oneOf":
			if matches != 1 {
				return fmt.Errorf("%s matches %d oneOf branches", path, matches)
			}
		}
	}
	if child, present := m["not"]; present {
		if err := s.validate(child, value, path, depth+1); err == nil {
			return fmt.Errorf("%s matches the forbidden not schema", path)
		}
	}
	if err := s.validateNumber(m, value, path); err != nil {
		return err
	}
	if err := s.validateString(m, value, path); err != nil {
		return err
	}
	if err := s.validateArray(m, value, path, depth); err != nil {
		return err
	}
	return s.validateObject(m, value, path, depth)
}

func matchesSchemaType(typ, value any) bool {
	for _, name := range typeNames(typ) {
		switch name {
		case "null":
			if value == nil {
				return true
			}
		case "boolean":
			if _, ok := value.(bool); ok {
				return true
			}
		case "object":
			if _, ok := value.(map[string]any); ok {
				return true
			}
		case "array":
			if _, ok := value.([]any); ok {
				return true
			}
		case "number":
			if _, ok := numeric(value); ok {
				return true
			}
		case "integer":
			if n, ok := numeric(value); ok && !math.IsInf(n, 0) && !math.IsNaN(n) && math.Trunc(n) == n {
				return true
			}
		case "string":
			if _, ok := value.(string); ok {
				return true
			}
		}
	}
	return false
}

func typeNames(typ any) []string {
	if name, ok := typ.(string); ok {
		return []string{name}
	}
	list, _ := typ.([]any)
	out := make([]string, 0, len(list))
	for _, entry := range list {
		if name, ok := entry.(string); ok {
			out = append(out, name)
		}
	}
	return out
}

func valueType(value any) string {
	if value == nil {
		return "null"
	}
	switch value.(type) {
	case bool:
		return "boolean"
	case string:
		return "string"
	case map[string]any:
		return "object"
	case []any:
		return "array"
	}
	return "number"
}

func numeric(value any) (float64, bool) {
	switch n := value.(type) {
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case float32:
		return float64(n), true
	case float64:
		return n, !math.IsInf(n, 0) && !math.IsNaN(n)
	}
	return 0, false
}

func (s *Schema) validateNumber(m map[string]any, value any, path string) error {
	n, ok := numeric(value)
	if !ok {
		return nil
	}
	checks := []struct {
		keyword string
		compare func(float64, float64) bool
	}{
		{"minimum", func(a, b float64) bool { return a >= b }},
		{"maximum", func(a, b float64) bool { return a <= b }},
		{"exclusiveMinimum", func(a, b float64) bool { return a > b }},
		{"exclusiveMaximum", func(a, b float64) bool { return a < b }},
	}
	for _, check := range checks {
		if bound, present := m[check.keyword]; present {
			b, ok := numeric(bound)
			if !ok || !check.compare(n, b) {
				return fmt.Errorf("%s violates %s %v", path, check.keyword, bound)
			}
		}
	}
	if factor, present := m["multipleOf"]; present {
		f, ok := numeric(factor)
		if !ok || f <= 0 || math.Abs(math.Mod(n, f)) > 1e-9 {
			return fmt.Errorf("%s is not a multiple of %v", path, factor)
		}
	}
	return nil
}

func (s *Schema) validateString(m map[string]any, value any, path string) error {
	text, ok := value.(string)
	if !ok {
		return nil
	}
	length := len([]rune(text))
	if bound, present := numberAsInt(m["minLength"]); present && length < bound {
		return fmt.Errorf("%s is shorter than minLength %d", path, bound)
	}
	if bound, present := numberAsInt(m["maxLength"]); present && length > bound {
		return fmt.Errorf("%s is longer than maxLength %d", path, bound)
	}
	if pattern, present := m["pattern"].(string); present {
		re, err := regexp.Compile(pattern)
		if err != nil || !re.MatchString(text) {
			return fmt.Errorf("%s does not match pattern", path)
		}
	}
	return nil
}

func (s *Schema) validateArray(m map[string]any, value any, path string, depth int) error {
	list, ok := value.([]any)
	if !ok {
		return nil
	}
	if bound, present := numberAsInt(m["minItems"]); present && len(list) < bound {
		return fmt.Errorf("%s has fewer than %d items", path, bound)
	}
	if bound, present := numberAsInt(m["maxItems"]); present && len(list) > bound {
		return fmt.Errorf("%s has more than %d items", path, bound)
	}
	if unique, _ := m["uniqueItems"].(bool); unique {
		for i := range list {
			for j := i + 1; j < len(list); j++ {
				if jsonEqual(list[i], list[j]) {
					return fmt.Errorf("%s items %d and %d are not unique", path, i, j)
				}
			}
		}
	}
	if prefix, present := m["prefixItems"].([]any); present {
		for i, child := range prefix {
			if i >= len(list) {
				break
			}
			if err := s.validate(child, list[i], fmt.Sprintf("%s[%d]", path, i), depth+1); err != nil {
				return err
			}
		}
	}
	if child, present := m["items"]; present {
		start := 0
		if prefix, tuple := m["prefixItems"].([]any); tuple {
			start = len(prefix)
		}
		for i := start; i < len(list); i++ {
			if err := s.validate(child, list[i], fmt.Sprintf("%s[%d]", path, i), depth+1); err != nil {
				return err
			}
		}
	}
	if child, present := m["contains"]; present {
		found := false
		for i, item := range list {
			if err := s.validate(child, item, fmt.Sprintf("%s[%d]", path, i), depth+1); err == nil {
				found = true
				break
			}
		}
		if !found {
			return fmt.Errorf("%s has no item matching contains", path)
		}
	}
	return nil
}

func (s *Schema) validateObject(m map[string]any, value any, path string, depth int) error {
	object, ok := value.(map[string]any)
	if !ok {
		return nil
	}
	if bound, present := numberAsInt(m["minProperties"]); present && len(object) < bound {
		return fmt.Errorf("%s has fewer than %d properties", path, bound)
	}
	if bound, present := numberAsInt(m["maxProperties"]); present && len(object) > bound {
		return fmt.Errorf("%s has more than %d properties", path, bound)
	}
	required, _ := m["required"].([]any)
	for _, name := range required {
		key := name.(string)
		if _, present := object[key]; !present {
			return fmt.Errorf("%s.%s is required", path, key)
		}
	}
	properties, _ := m["properties"].(map[string]any)
	patterns, _ := m["patternProperties"].(map[string]any)
	patternNames := make([]string, 0, len(patterns))
	for pattern := range patterns {
		patternNames = append(patternNames, pattern)
	}
	sort.Strings(patternNames)
	keys := make([]string, 0, len(object))
	for key := range object {
		keys = append(keys, key)
	}
	sort.Strings(keys)
	for _, key := range keys {
		matched := false
		if child, present := properties[key]; present {
			matched = true
			if err := s.validate(child, object[key], path+"."+key, depth+1); err != nil {
				return err
			}
		}
		for _, pattern := range patternNames {
			child := patterns[pattern]
			re, err := regexp.Compile(pattern)
			if err != nil {
				return err
			}
			if re.MatchString(key) {
				matched = true
				if err := s.validate(child, object[key], path+"."+key, depth+1); err != nil {
					return err
				}
			}
		}
		if matched {
			continue
		}
		if additional, present := m["additionalProperties"]; present {
			if allowed, ok := additional.(bool); ok {
				if !allowed {
					return fmt.Errorf("%s.%s is an additional property", path, key)
				}
				continue
			}
			if err := s.validate(additional, object[key], path+"."+key, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

func numberAsInt(value any) (int, bool) {
	n, ok := numeric(value)
	if !ok || n < 0 || math.Trunc(n) != n || n > float64(^uint(0)>>1) {
		return 0, false
	}
	return int(n), true
}

func jsonEqual(a, b any) bool {
	left, leftErr := normalizedJSON(a)
	right, rightErr := normalizedJSON(b)
	return leftErr == nil && rightErr == nil && bytes.Equal(left, right)
}
