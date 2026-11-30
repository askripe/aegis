package registry

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"reflect"
	"regexp"
	"strconv"
	"strings"
	"unicode/utf8"
)

var schemaKeywords = map[string]bool{
	"type": true, "properties": true, "required": true,
	"additionalProperties": true, "items": true, "enum": true,
	"const": true, "minimum": true, "maximum": true,
	"minLength": true, "maxLength": true, "pattern": true,
	"maxItems": true, "oneOf": true, "$defs": true, "$ref": true,
}

// ValidateSchema rejects every keyword outside the REG-3 draft 2020-12 subset.
func ValidateSchema(document json.RawMessage) error {
	if len(document) == 0 {
		return fmt.Errorf("%w: schema is absent", ErrManifestInvalid)
	}
	value, err := decodeJSONValue(document)
	if err != nil {
		return fmt.Errorf("%w: schema is not JSON: %v", ErrManifestInvalid, err)
	}
	return validateSchemaNode(value, value, "$", make(map[string]bool))
}

func validateSchemaNode(node, root any, path string, checking map[string]bool) error {
	object, ok := node.(map[string]any)
	if !ok {
		return fmt.Errorf("%w: %s must be a schema object", ErrManifestInvalid, path)
	}
	if checking[path] {
		return nil
	}
	checking[path] = true
	defer delete(checking, path)
	for keyword, value := range object {
		if !schemaKeywords[keyword] {
			return fmt.Errorf("%w: %s uses unsupported keyword %s", ErrManifestInvalid, path, keyword)
		}
		var err error
		switch keyword {
		case "type":
			err = validateSchemaType(value)
		case "properties", "$defs":
			var children map[string]any
			children, ok = value.(map[string]any)
			if !ok {
				err = errors.New("must be an object")
				break
			}
			for name, child := range children {
				if err = validateSchemaNode(child, root, path+"/"+keyword+"/"+escapePointer(name), checking); err != nil {
					return err
				}
			}
		case "items":
			err = validateSchemaNode(value, root, path+"/items", checking)
		case "additionalProperties":
			switch typed := value.(type) {
			case bool:
			case map[string]any:
				err = validateSchemaNode(typed, root, path+"/additionalProperties", checking)
			default:
				err = errors.New("must be boolean or a schema")
			}
		case "required":
			var values []any
			values, ok = value.([]any)
			if !ok {
				err = errors.New("must be an array")
				break
			}
			seen := make(map[string]bool)
			for _, item := range values {
				text, valid := item.(string)
				if !valid || seen[text] {
					err = errors.New("must contain unique strings")
					break
				}
				seen[text] = true
			}
		case "enum":
			var values []any
			values, ok = value.([]any)
			if !ok || len(values) == 0 {
				err = errors.New("must be a non-empty array")
				break
			}
			for left := range values {
				for right := left + 1; right < len(values); right++ {
					if jsonEqual(values[left], values[right]) {
						err = errors.New("must contain unique values")
						break
					}
				}
			}
		case "minimum", "maximum":
			_, ok = value.(json.Number)
			if !ok {
				err = errors.New("must be a number")
			}
		case "minLength", "maxLength", "maxItems":
			err = validateNonnegativeInteger(value)
		case "pattern":
			var expression string
			expression, ok = value.(string)
			if ok {
				_, err = regexp.Compile(expression)
			} else {
				err = errors.New("must be a string")
			}
		case "oneOf":
			var alternatives []any
			alternatives, ok = value.([]any)
			if !ok || len(alternatives) == 0 {
				err = errors.New("must be a non-empty array")
				break
			}
			for index, alternative := range alternatives {
				if err = validateSchemaNode(alternative, root, path+"/oneOf/"+strconv.Itoa(index), checking); err != nil {
					return err
				}
			}
		case "$ref":
			var reference string
			reference, ok = value.(string)
			if !ok || !strings.HasPrefix(reference, "#") {
				err = errors.New("must be a local JSON pointer")
				break
			}
			var resolved any
			resolved, err = resolveReference(root, reference)
			referenceKey := "ref:" + reference
			if err == nil && !checking[referenceKey] {
				checking[referenceKey] = true
				err = validateSchemaNode(resolved, root, path+"/$ref", checking)
				delete(checking, referenceKey)
			}
		}
		if err != nil {
			return fmt.Errorf("%w: %s/%s: %v", ErrManifestInvalid, path, keyword, err)
		}
	}
	return nil
}

func validateSchemaType(value any) error {
	valid := func(text string) bool {
		switch text {
		case "object", "array", "string", "number", "integer", "boolean", "null":
			return true
		default:
			return false
		}
	}
	if text, ok := value.(string); ok {
		if !valid(text) {
			return errors.New("unknown JSON type")
		}
		return nil
	}
	values, ok := value.([]any)
	if !ok || len(values) == 0 {
		return errors.New("type must be a string or non-empty array")
	}
	seen := make(map[string]bool)
	for _, item := range values {
		text, ok := item.(string)
		if !ok || !valid(text) || seen[text] {
			return errors.New("type array must contain unique known types")
		}
		seen[text] = true
	}
	return nil
}

func validateNonnegativeInteger(value any) error {
	number, ok := value.(json.Number)
	if !ok || !isInteger(number) {
		return errors.New("must be a nonnegative integer")
	}
	rat, ok := numberRat(number)
	if !ok || compareRat(rat, new(big.Rat)) < 0 {
		return errors.New("must be a nonnegative integer")
	}
	return nil
}

// ValidateArguments applies every live schema. An empty schema set still checks
// the EFC requirement that args is a JSON object.
func ValidateArguments(schemas []json.RawMessage, args json.RawMessage) error {
	value, err := decodeJSONValue(args)
	if err != nil {
		return fmt.Errorf("%w: args is not one JSON value", ErrArgsSchema)
	}
	if _, ok := value.(map[string]any); !ok {
		return fmt.Errorf("%w: args must be an object", ErrArgsSchema)
	}
	for index, document := range schemas {
		if err := ValidateSchema(document); err != nil {
			return fmt.Errorf("%w: schema %d is invalid", ErrArgsSchema, index)
		}
		schema, err := decodeJSONValue(document)
		if err != nil {
			return fmt.Errorf("%w: schema %d is invalid", ErrArgsSchema, index)
		}
		if err := validateValue(schema, schema, value, "$", "$", make(map[string]bool)); err != nil {
			return fmt.Errorf("%w: schema %d: %v", ErrArgsSchema, index, err)
		}
	}
	return nil
}

func validateValue(schema, root, value any, schemaPath, valuePath string, seen map[string]bool) error {
	object, ok := schema.(map[string]any)
	if !ok {
		return errors.New("invalid schema object")
	}
	if reference, present := object["$ref"].(string); present {
		key := reference + "@" + valuePath
		if seen[key] {
			return nil
		}
		seen[key] = true
		defer delete(seen, key)
		resolved, err := resolveReference(root, reference)
		if err != nil {
			return err
		}
		if err := validateValue(resolved, root, value, reference, valuePath, seen); err != nil {
			return err
		}
	}
	if declared, present := object["type"]; present && !matchesType(declared, value) {
		return fmt.Errorf("%s has the wrong type", valuePath)
	}
	if expected, present := object["const"]; present && !jsonEqual(expected, value) {
		return fmt.Errorf("%s does not equal const", valuePath)
	}
	if alternatives, present := object["enum"].([]any); present {
		matched := false
		for _, alternative := range alternatives {
			if jsonEqual(alternative, value) {
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("%s is not in enum", valuePath)
		}
	}
	if alternatives, present := object["oneOf"].([]any); present {
		matches := 0
		for _, alternative := range alternatives {
			branchSeen := make(map[string]bool, len(seen))
			for key, item := range seen {
				branchSeen[key] = item
			}
			if validateValue(alternative, root, value, schemaPath, valuePath, branchSeen) == nil {
				matches++
			}
		}
		if matches != 1 {
			return fmt.Errorf("%s matches %d oneOf branches", valuePath, matches)
		}
	}
	if number, ok := value.(json.Number); ok {
		actual, _ := numberRat(number)
		if minimum, present := object["minimum"].(json.Number); present {
			bound, _ := numberRat(minimum)
			if actual.Cmp(bound) < 0 {
				return fmt.Errorf("%s is below minimum", valuePath)
			}
		}
		if maximum, present := object["maximum"].(json.Number); present {
			bound, _ := numberRat(maximum)
			if actual.Cmp(bound) > 0 {
				return fmt.Errorf("%s is above maximum", valuePath)
			}
		}
	}
	if text, ok := value.(string); ok {
		length := utf8.RuneCountInString(text)
		if comparison, present := compareIntegerKeyword(object, "minLength", length); present && comparison < 0 {
			return fmt.Errorf("%s is shorter than minLength", valuePath)
		}
		if comparison, present := compareIntegerKeyword(object, "maxLength", length); present && comparison > 0 {
			return fmt.Errorf("%s is longer than maxLength", valuePath)
		}
		if pattern, present := object["pattern"].(string); present {
			matched, err := regexp.MatchString(pattern, text)
			if err != nil || !matched {
				return fmt.Errorf("%s does not match pattern", valuePath)
			}
		}
	}
	if values, ok := value.([]any); ok {
		if comparison, present := compareIntegerKeyword(object, "maxItems", len(values)); present && comparison > 0 {
			return fmt.Errorf("%s exceeds maxItems", valuePath)
		}
		if itemSchema, present := object["items"]; present {
			for index, item := range values {
				if err := validateValue(itemSchema, root, item, schemaPath+"/items", valuePath+"/"+strconv.Itoa(index), seen); err != nil {
					return err
				}
			}
		}
	}
	if values, ok := value.(map[string]any); ok {
		if required, present := object["required"].([]any); present {
			for _, item := range required {
				name := item.(string)
				if _, present := values[name]; !present {
					return fmt.Errorf("%s is missing required property %s", valuePath, name)
				}
			}
		}
		properties, _ := object["properties"].(map[string]any)
		for name, item := range values {
			if propertySchema, present := properties[name]; present {
				if err := validateValue(propertySchema, root, item, schemaPath+"/properties/"+escapePointer(name), valuePath+"/"+escapePointer(name), seen); err != nil {
					return err
				}
				continue
			}
			if additional, present := object["additionalProperties"]; present {
				switch typed := additional.(type) {
				case bool:
					if !typed {
						return fmt.Errorf("%s contains additional property %s", valuePath, name)
					}
				case map[string]any:
					if err := validateValue(typed, root, item, schemaPath+"/additionalProperties", valuePath+"/"+escapePointer(name), seen); err != nil {
						return err
					}
				}
			}
		}
	}
	return nil
}

func matchesType(declared, value any) bool {
	matches := func(kind string) bool {
		switch kind {
		case "object":
			_, ok := value.(map[string]any)
			return ok
		case "array":
			_, ok := value.([]any)
			return ok
		case "string":
			_, ok := value.(string)
			return ok
		case "number":
			_, ok := value.(json.Number)
			return ok
		case "integer":
			number, ok := value.(json.Number)
			return ok && isInteger(number)
		case "boolean":
			_, ok := value.(bool)
			return ok
		case "null":
			return value == nil
		default:
			return false
		}
	}
	if kind, ok := declared.(string); ok {
		return matches(kind)
	}
	for _, item := range declared.([]any) {
		if matches(item.(string)) {
			return true
		}
	}
	return false
}

func compareIntegerKeyword(object map[string]any, name string, actual int) (int, bool) {
	number, ok := object[name].(json.Number)
	if !ok {
		return 0, false
	}
	bound, valid := numberRat(number)
	if !valid {
		return 0, false
	}
	return big.NewRat(int64(actual), 1).Cmp(bound), true
}

func isInteger(number json.Number) bool {
	value, ok := numberRat(number)
	return ok && value.IsInt()
}

func numberRat(number json.Number) (*big.Rat, bool) {
	value, ok := new(big.Rat).SetString(number.String())
	if !ok {
		return new(big.Rat), false
	}
	return value, true
}

func compareRat(left, right *big.Rat) int { return left.Cmp(right) }

func resolveReference(root any, reference string) (any, error) {
	if reference == "#" {
		return root, nil
	}
	if !strings.HasPrefix(reference, "#/") {
		return nil, errors.New("local reference must be a JSON pointer")
	}
	current := root
	for _, encoded := range strings.Split(strings.TrimPrefix(reference, "#/"), "/") {
		part := strings.ReplaceAll(strings.ReplaceAll(encoded, "~1", "/"), "~0", "~")
		object, ok := current.(map[string]any)
		if !ok {
			return nil, errors.New("local reference does not resolve")
		}
		current, ok = object[part]
		if !ok {
			return nil, errors.New("local reference does not resolve")
		}
	}
	return current, nil
}

func escapePointer(value string) string {
	return strings.ReplaceAll(strings.ReplaceAll(value, "~", "~0"), "/", "~1")
}

func decodeJSONValue(data []byte) (any, error) {
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, err
	}
	var extra any
	if err := decoder.Decode(&extra); err != io.EOF {
		if err == nil {
			return nil, errors.New("multiple JSON values")
		}
		return nil, err
	}
	return value, nil
}

func jsonEqual(left, right any) bool {
	leftNumber, leftOK := left.(json.Number)
	rightNumber, rightOK := right.(json.Number)
	if leftOK || rightOK {
		if !leftOK || !rightOK {
			return false
		}
		leftRat, leftValid := numberRat(leftNumber)
		rightRat, rightValid := numberRat(rightNumber)
		return leftValid && rightValid && leftRat.Cmp(rightRat) == 0
	}
	switch typed := left.(type) {
	case []any:
		other, ok := right.([]any)
		if !ok || len(typed) != len(other) {
			return false
		}
		for index := range typed {
			if !jsonEqual(typed[index], other[index]) {
				return false
			}
		}
		return true
	case map[string]any:
		other, ok := right.(map[string]any)
		if !ok || len(typed) != len(other) {
			return false
		}
		for key, value := range typed {
			otherValue, present := other[key]
			if !present || !jsonEqual(value, otherValue) {
				return false
			}
		}
		return true
	default:
		return reflect.DeepEqual(left, right)
	}
}

// finiteNumber rejects non-finite values produced by Go-side manifest builders.
func finiteNumber(value float64) bool { return !math.IsNaN(value) && !math.IsInf(value, 0) }
