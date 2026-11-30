package effector

import (
	"encoding/json"
	"fmt"
	"math"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

var allowedSchemaKeywords = map[string]bool{
	"type": true, "properties": true, "required": true, "additionalProperties": true,
	"items": true, "enum": true, "const": true, "minimum": true, "maximum": true,
	"minLength": true, "maxLength": true, "pattern": true, "maxItems": true,
	"oneOf": true, "$defs": true, "$ref": true,
}

// SchemaError names a validation path but never the rejected argument value.
type SchemaError struct {
	Path   string
	Reason string
}

func (e *SchemaError) Error() string { return e.Path + ": " + e.Reason }

// ValidateSchemaDocument restricts manifests to the documented local subset.
func ValidateSchemaDocument(schema map[string]any) error {
	if schema == nil {
		return fmt.Errorf("schema is required")
	}
	_, err := validateSchemaNode(schema, schema, "$", 0)
	return err
}

func validateSchemaNode(schema, root map[string]any, path string, depth int) (map[string]any, error) {
	if depth > 64 {
		return nil, fmt.Errorf("%s: schema nesting exceeds 64", path)
	}
	for keyword, value := range schema {
		if !allowedSchemaKeywords[keyword] {
			return nil, fmt.Errorf("%s: unsupported schema keyword %s", path, keyword)
		}
		switch keyword {
		case "type":
			if err := validateSchemaTypeDeclaration(value); err != nil {
				return nil, fmt.Errorf("%s.type: %w", path, err)
			}
		case "properties", "$defs":
			entries, ok := value.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s.%s: object required", path, keyword)
			}
			for name, raw := range entries {
				child, ok := raw.(map[string]any)
				if !ok {
					return nil, fmt.Errorf("%s.%s.%s: schema object required", path, keyword, name)
				}
				if _, err := validateSchemaNode(child, root, path+"."+keyword+"."+name, depth+1); err != nil {
					return nil, err
				}
			}
		case "items", "additionalProperties":
			if keyword == "additionalProperties" {
				if _, ok := value.(bool); ok {
					continue
				}
			}
			child, ok := value.(map[string]any)
			if !ok {
				return nil, fmt.Errorf("%s.%s: schema object required", path, keyword)
			}
			if _, err := validateSchemaNode(child, root, path+"."+keyword, depth+1); err != nil {
				return nil, err
			}
		case "required":
			items, ok := value.([]any)
			if !ok {
				return nil, fmt.Errorf("%s.required: array required", path)
			}
			seen := make(map[string]bool)
			for _, raw := range items {
				name, ok := raw.(string)
				if !ok || name == "" || seen[name] {
					return nil, fmt.Errorf("%s.required: unique property names required", path)
				}
				seen[name] = true
			}
		case "enum", "oneOf":
			items, ok := value.([]any)
			if !ok || len(items) == 0 {
				return nil, fmt.Errorf("%s.%s: nonempty array required", path, keyword)
			}
			if keyword == "oneOf" {
				for index, raw := range items {
					child, ok := raw.(map[string]any)
					if !ok {
						return nil, fmt.Errorf("%s.oneOf: schema objects required", path)
					}
					if _, err := validateSchemaNode(child, root, fmt.Sprintf("%s.oneOf[%d]", path, index), depth+1); err != nil {
						return nil, err
					}
				}
			}
		case "minimum", "maximum":
			if _, ok := numberValue(value); !ok {
				return nil, fmt.Errorf("%s.%s: number required", path, keyword)
			}
		case "minLength", "maxLength", "maxItems":
			number, ok := numberValue(value)
			if !ok || number < 0 || math.Trunc(number) != number {
				return nil, fmt.Errorf("%s.%s: nonnegative integer required", path, keyword)
			}
		case "pattern":
			text, ok := value.(string)
			if !ok {
				return nil, fmt.Errorf("%s.pattern: string required", path)
			}
			if _, err := regexp.Compile(text); err != nil {
				return nil, fmt.Errorf("%s.pattern: invalid regular expression", path)
			}
		case "$ref":
			text, ok := value.(string)
			if !ok || !strings.HasPrefix(text, "#/") || strings.Contains(text, "://") {
				return nil, fmt.Errorf("%s.$ref: local reference required", path)
			}
			resolved, err := resolveSchemaRef(root, text)
			if err != nil {
				return nil, fmt.Errorf("%s.$ref: %w", path, err)
			}
			if _, err := validateSchemaNode(resolved, root, path+".$ref", depth+1); err != nil {
				return nil, err
			}
		}
	}
	return schema, nil
}

func validSchemaType(value string) bool {
	switch value {
	case "object", "array", "string", "number", "integer", "boolean", "null":
		return true
	default:
		return false
	}
}

func validateSchemaTypeDeclaration(value any) error {
	if text, ok := value.(string); ok {
		if !validSchemaType(text) {
			return fmt.Errorf("invalid type")
		}
		return nil
	}
	values, ok := value.([]any)
	if !ok || len(values) == 0 {
		return fmt.Errorf("type must be a string or non-empty array")
	}
	seen := make(map[string]bool, len(values))
	for _, item := range values {
		text, ok := item.(string)
		if !ok || !validSchemaType(text) || seen[text] {
			return fmt.Errorf("type array must contain unique known types")
		}
		seen[text] = true
	}
	return nil
}

func matchesSchemaTypeDeclaration(declared any, value any) bool {
	if text, ok := declared.(string); ok {
		return matchesSchemaType(text, value)
	}
	values, ok := declared.([]any)
	if !ok {
		return false
	}
	for _, item := range values {
		text, ok := item.(string)
		if ok && matchesSchemaType(text, value) {
			return true
		}
	}
	return false
}

func resolveSchemaRef(root map[string]any, ref string) (map[string]any, error) {
	if ref == "#" {
		return root, nil
	}
	parts := strings.Split(strings.TrimPrefix(ref, "#/"), "/")
	var current any = root
	for _, part := range parts {
		part = strings.ReplaceAll(strings.ReplaceAll(part, "~1", "/"), "~0", "~")
		object, ok := current.(map[string]any)
		if !ok {
			return nil, fmt.Errorf("reference does not identify a schema")
		}
		current, ok = object[part]
		if !ok {
			return nil, fmt.Errorf("reference not found")
		}
	}
	resolved, ok := current.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("reference does not identify a schema")
	}
	return resolved, nil
}

// ValidateValue checks one decoded JSON value against the manifest subset.
func ValidateValue(schema map[string]any, value any) error {
	if err := ValidateSchemaDocument(schema); err != nil {
		return err
	}
	return validateValue(schema, schema, value, "$", 0)
}

func validateValue(schema, root map[string]any, value any, path string, depth int) error {
	if depth > 64 {
		return &SchemaError{Path: path, Reason: "reference nesting exceeds 64"}
	}
	if ref, ok := schema["$ref"].(string); ok {
		resolved, err := resolveSchemaRef(root, ref)
		if err != nil {
			return &SchemaError{Path: path, Reason: "unresolved local reference"}
		}
		if err := validateValue(resolved, root, value, path, depth+1); err != nil {
			return err
		}
	}
	if declared, ok := schema["type"]; ok && !matchesSchemaTypeDeclaration(declared, value) {
		return &SchemaError{Path: path, Reason: "type mismatch"}
	}
	if constant, ok := schema["const"]; ok && !jsonEqual(constant, value) {
		return &SchemaError{Path: path, Reason: "const mismatch"}
	}
	if choices, ok := schema["enum"].([]any); ok {
		matched := false
		for _, choice := range choices {
			if jsonEqual(choice, value) {
				matched = true
				break
			}
		}
		if !matched {
			return &SchemaError{Path: path, Reason: "enum mismatch"}
		}
	}
	if alternatives, ok := schema["oneOf"].([]any); ok {
		matches := 0
		for _, raw := range alternatives {
			child := raw.(map[string]any)
			if validateValue(child, root, value, path, depth+1) == nil {
				matches++
			}
		}
		if matches != 1 {
			return &SchemaError{Path: path, Reason: "oneOf requires exactly one match"}
		}
	}
	if number, ok := numberValue(value); ok {
		if minimum, exists := schema["minimum"]; exists {
			bound, _ := numberValue(minimum)
			if number < bound {
				return &SchemaError{Path: path, Reason: "below minimum"}
			}
		}
		if maximum, exists := schema["maximum"]; exists {
			bound, _ := numberValue(maximum)
			if number > bound {
				return &SchemaError{Path: path, Reason: "above maximum"}
			}
		}
	}
	if text, ok := value.(string); ok {
		length := utf8.RuneCountInString(text)
		if raw, exists := schema["minLength"]; exists {
			minimum, _ := numberValue(raw)
			if float64(length) < minimum {
				return &SchemaError{Path: path, Reason: "below minLength"}
			}
		}
		if raw, exists := schema["maxLength"]; exists {
			maximum, _ := numberValue(raw)
			if float64(length) > maximum {
				return &SchemaError{Path: path, Reason: "above maxLength"}
			}
		}
		if raw, exists := schema["pattern"]; exists {
			pattern := regexp.MustCompile(raw.(string))
			if !pattern.MatchString(text) {
				return &SchemaError{Path: path, Reason: "pattern mismatch"}
			}
		}
	}
	if object, ok := value.(map[string]any); ok {
		properties, _ := schema["properties"].(map[string]any)
		if required, ok := schema["required"].([]any); ok {
			for _, raw := range required {
				name := raw.(string)
				if _, present := object[name]; !present {
					return &SchemaError{Path: path, Reason: "missing required property " + name}
				}
			}
		}
		for name, childValue := range object {
			raw, known := properties[name]
			if known {
				if err := validateValue(raw.(map[string]any), root, childValue, path+"."+name, depth+1); err != nil {
					return err
				}
				continue
			}
			switch additional := schema["additionalProperties"].(type) {
			case bool:
				if !additional {
					return &SchemaError{Path: path, Reason: "unknown property " + name}
				}
			case map[string]any:
				if err := validateValue(additional, root, childValue, path+"."+name, depth+1); err != nil {
					return err
				}
			}
		}
	}
	if array, ok := value.([]any); ok {
		if raw, exists := schema["maxItems"]; exists {
			maximum, _ := numberValue(raw)
			if float64(len(array)) > maximum {
				return &SchemaError{Path: path, Reason: "above maxItems"}
			}
		}
		if raw, exists := schema["items"]; exists {
			child := raw.(map[string]any)
			for index, item := range array {
				if err := validateValue(child, root, item, fmt.Sprintf("%s[%d]", path, index), depth+1); err != nil {
					return err
				}
			}
		}
	}
	return nil
}

func matchesSchemaType(expected string, value any) bool {
	switch expected {
	case "object":
		_, ok := value.(map[string]any)
		return ok
	case "array":
		_, ok := value.([]any)
		return ok
	case "string":
		_, ok := value.(string)
		return ok
	case "boolean":
		_, ok := value.(bool)
		return ok
	case "null":
		return value == nil
	case "number":
		_, ok := numberValue(value)
		return ok
	case "integer":
		number, ok := numberValue(value)
		return ok && !math.IsInf(number, 0) && !math.IsNaN(number) && math.Trunc(number) == number
	default:
		return false
	}
}

func numberValue(value any) (float64, bool) {
	switch number := value.(type) {
	case json.Number:
		parsed, err := strconv.ParseFloat(number.String(), 64)
		return parsed, err == nil && !math.IsInf(parsed, 0) && !math.IsNaN(parsed)
	case float64:
		return number, !math.IsInf(number, 0) && !math.IsNaN(number)
	case float32:
		return float64(number), true
	case int:
		return float64(number), true
	case int64:
		return float64(number), true
	case int32:
		return float64(number), true
	case uint64:
		return float64(number), true
	case uint:
		return float64(number), true
	default:
		return 0, false
	}
}

func jsonEqual(left, right any) bool {
	l, le := json.Marshal(left)
	r, re := json.Marshal(right)
	return le == nil && re == nil && string(l) == string(r)
}
