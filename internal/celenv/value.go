package celenv

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/google/cel-go/common/types"
	"github.com/google/cel-go/common/types/ref"
	"github.com/google/cel-go/common/types/traits"
)

// Value is one CEL value: a step output, an input field, a parameter, the
// result of an evaluation. The zero Value is null.
type Value struct{ v ref.Val }

// Null is the CEL null.
func Null() Value { return Value{v: types.NullValue} }

// String is a CEL string.
func String(s string) Value { return Value{v: types.String(s)} }

// Int is a CEL int.
func Int(i int64) Value { return Value{v: types.Int(i)} }

// Bool is a CEL bool.
func Bool(b bool) Value { return Value{v: types.Bool(b)} }

// Bytes is a CEL bytes value (the output of store_get).
func Bytes(b []byte) Value { return Value{v: types.Bytes(append([]byte(nil), b...))} }

// FromNative converts the encoding/json representation of a value, time.Time,
// or time.Duration to a CEL value. It is the inverse of Native for process
// inputs; maps and slices are converted recursively by CEL's standard adapter.
func FromNative(v any) (Value, error) {
	switch x := v.(type) {
	case json.Number:
		n, err := numbers(x)
		if err != nil {
			return Value{}, err
		}
		v = n
	case float32, float64:
		f, err := strconv.ParseFloat(fmt.Sprint(x), 64)
		if err != nil || math.IsInf(f, 0) || math.IsNaN(f) {
			return Value{}, fmt.Errorf("non-finite number has no CEL value")
		}
		v = f
	}
	out := types.DefaultTypeAdapter.NativeToValue(v)
	if types.IsError(out) {
		return Value{}, fmt.Errorf("%s", out.(*types.Err).String())
	}
	return Value{v: out}, nil
}

// List is a CEL list of the values in order (the output of a for_each step).
func List(vs []Value) Value {
	elems := make([]ref.Val, len(vs))
	for i, v := range vs {
		elems[i] = v.val()
	}
	return Value{v: types.NewRefValList(types.DefaultTypeAdapter, elems)}
}

// Map is a CEL map of string keys (input, params, the output of get_ticket).
func Map(m map[string]Value) Value {
	out := make(map[ref.Val]ref.Val, len(m))
	for k, v := range m {
		out[types.String(k)] = v.val()
	}
	return Value{v: types.NewRefValMap(types.DefaultTypeAdapter, out)}
}

// Input builds the closed input value with id, data, and raw fields.
// See openspec/specs/procedure-runtime/spec.md, PRC-6.
func Input(id string, data Value, raw string) Value {
	return Map(map[string]Value{"id": String(id), "data": data, "raw": String(raw)})
}

func (v Value) val() ref.Val {
	if v.v == nil {
		return types.NullValue
	}
	return v.v
}

// IsNull reports whether v is null.
func (v Value) IsNull() bool { return v.val() == types.NullValue }

// AsString returns the string of a CEL string.
func (v Value) AsString() (string, bool) {
	s, ok := v.val().(types.String)
	return string(s), ok
}

// AsBool returns the bool of a CEL bool.
func (v Value) AsBool() (bool, bool) {
	b, ok := v.val().(types.Bool)
	return bool(b), ok
}

// AsInt returns the int64 of a CEL int.
func (v Value) AsInt() (int64, bool) {
	i, ok := v.val().(types.Int)
	return int64(i), ok
}

// AsTimestamp returns the Go time of a CEL timestamp.
func (v Value) AsTimestamp() (time.Time, bool) {
	t, ok := v.val().(types.Timestamp)
	return t.Time, ok
}

// AsDuration returns the Go duration of a CEL duration.
func (v Value) AsDuration() (time.Duration, bool) {
	d, ok := v.val().(types.Duration)
	return d.Duration, ok
}

// AsMap returns the string-keyed members of a CEL map.
func (v Value) AsMap() (map[string]Value, bool) {
	m, ok := v.val().(traits.Mapper)
	if !ok {
		return nil, false
	}
	out := map[string]Value{}
	it := m.Iterator()
	for it.HasNext() == types.True {
		k := it.Next()
		ks, ok := k.(types.String)
		if !ok {
			return nil, false
		}
		out[string(ks)] = Value{v: m.Get(k)}
	}
	return out, true
}

// AsList returns the elements of a CEL list.
func (v Value) AsList() ([]Value, bool) {
	l, ok := v.val().(traits.Lister)
	if !ok {
		return nil, false
	}
	n, ok := l.Size().(types.Int)
	if !ok {
		return nil, false
	}
	out := make([]Value, 0, int(n))
	for i := types.Int(0); i < n; i++ {
		out = append(out, Value{v: l.Get(i)})
	}
	return out, true
}

// TypeName is the CEL type name of v (for error texts of the core).
func (v Value) TypeName() string { return v.val().Type().TypeName() }

// Native returns v as a Go value of the encoding/json form: nil, bool, int64,
// uint64, float64, string, []byte, []any, map[string]any. A map key that is
// not a string, or a value of another CEL type, is an error.
func (v Value) Native() (any, error) { return native(v.val()) }

func native(v ref.Val) (any, error) {
	switch x := v.(type) {
	case types.Null:
		return nil, nil
	case types.Bool:
		return bool(x), nil
	case types.Int:
		return int64(x), nil
	case types.Uint:
		return uint64(x), nil
	case types.Double:
		return float64(x), nil
	case types.String:
		return string(x), nil
	case types.Bytes:
		return []byte(x), nil
	}
	if m, ok := v.(traits.Mapper); ok {
		out := map[string]any{}
		it := m.Iterator()
		for it.HasNext() == types.True {
			k := it.Next()
			ks, ok := k.(types.String)
			if !ok {
				return nil, fmt.Errorf("map key of type %s is not a string", k.Type().TypeName())
			}
			e, err := native(m.Get(k))
			if err != nil {
				return nil, err
			}
			out[string(ks)] = e
		}
		return out, nil
	}
	if l, ok := v.(traits.Lister); ok {
		out := []any{}
		it := l.Iterator()
		for it.HasNext() == types.True {
			e, err := native(it.Next())
			if err != nil {
				return nil, err
			}
			out = append(out, e)
		}
		return out, nil
	}
	return nil, fmt.Errorf("a value of type %s has no JSON form", v.Type().TypeName())
}

// Field is one key and its Go value, in written order.
type Field struct {
	Key   string
	Value any
}

// Fields returns the entries of a CEL map in written order: the keys of the
// map literal (keys, from Program.LiteralKeys) first in that order, then any
// other key sorted, as encoding/json sorts map keys.
func (v Value) Fields(keys []string) ([]Field, error) {
	n, err := v.Native()
	if err != nil {
		return nil, err
	}
	m, ok := n.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("value of type %s is not a map", v.TypeName())
	}
	out := make([]Field, 0, len(m))
	seen := map[string]bool{}
	for _, k := range keys {
		if e, ok := m[k]; ok && !seen[k] {
			seen[k] = true
			out = append(out, Field{Key: k, Value: e})
		}
	}
	rest := []string{}
	for k := range m {
		if !seen[k] {
			rest = append(rest, k)
		}
	}
	sortStrings(rest)
	for _, k := range rest {
		out = append(out, Field{Key: k, Value: m[k]})
	}
	return out, nil
}

// JSON writes v as encoding/json writes it (compact, its string escaping, a
// CEL int as an integer); when keys is given (Program.LiteralKeys of the
// argument) the top-level map is written in that key order.
// See openspec/specs/procedure-runtime/spec.md, PRC-8.
func (v Value) JSON(keys []string) ([]byte, error) {
	if keys == nil {
		n, err := v.Native()
		if err != nil {
			return nil, err
		}
		return json.Marshal(n)
	}
	fs, err := v.Fields(keys)
	if err != nil {
		return nil, err
	}
	var b bytes.Buffer
	b.WriteByte('{')
	for i, f := range fs {
		if i > 0 {
			b.WriteByte(',')
		}
		k, err := json.Marshal(f.Key)
		if err != nil {
			return nil, err
		}
		e, err := json.Marshal(f.Value)
		if err != nil {
			return nil, err
		}
		b.Write(k)
		b.WriteByte(':')
		b.Write(e)
	}
	b.WriteByte('}')
	return b.Bytes(), nil
}

// DecodeJSON parses text with the rules of input.data: the
// text must be exactly one JSON value as json.Unmarshal into any accepts it,
// and the error is json.Unmarshal's (a number outside the float range
// included); a number whose text has no fraction and no exponent and fits a
// 64-bit signed integer is a CEL int, every other number a CEL double;
// duplicate keys keep the last.
// See openspec/specs/procedure-runtime/spec.md, PRC-6 and PRC-8.
func DecodeJSON(text []byte) (Value, error) {
	var probe any
	if err := json.Unmarshal(text, &probe); err != nil {
		return Value{}, err
	}
	d := json.NewDecoder(bytes.NewReader(text))
	d.UseNumber()
	var x any
	if err := d.Decode(&x); err != nil {
		return Value{}, err
	}
	n, err := numbers(x)
	if err != nil {
		return Value{}, err
	}
	return Value{v: types.DefaultTypeAdapter.NativeToValue(n)}, nil
}

// numbers applies the number rule to a value decoded with UseNumber.
func numbers(x any) (any, error) {
	switch t := x.(type) {
	case json.Number:
		s := t.String()
		if !strings.ContainsAny(s, ".eE") {
			if i, err := strconv.ParseInt(s, 10, 64); err == nil {
				return i, nil
			}
		}
		f, err := strconv.ParseFloat(s, 64)
		if err != nil || math.IsInf(f, 0) {
			return nil, fmt.Errorf("json: cannot unmarshal number %s into Go value of type float64", s)
		}
		return f, nil
	case map[string]any:
		for k, e := range t {
			n, err := numbers(e)
			if err != nil {
				return nil, err
			}
			t[k] = n
		}
		return t, nil
	case []any:
		for i, e := range t {
			n, err := numbers(e)
			if err != nil {
				return nil, err
			}
			t[i] = n
		}
		return t, nil
	}
	return x, nil
}

// errNotObject is the json_member_text error for a document that is not a JSON object.
var errNotObject = errors.New("json_member_text: the document is not a JSON object")

// MemberText is json_member_text: the JSON text of the member name of the
// JSON object doc, the last of duplicate keys, as map[string]json.RawMessage
// holds it.
func MemberText(doc, name string) (string, error) {
	var m map[string]json.RawMessage
	if err := json.Unmarshal([]byte(doc), &m); err != nil {
		return "", fmt.Errorf("json_member_text: %w", err)
	}
	if m == nil {
		return "", errNotObject
	}
	raw, ok := m[name]
	if !ok {
		return "", fmt.Errorf("json_member_text: the object has no member %q", name)
	}
	return string(raw), nil
}

func sortStrings(s []string) { sort.Strings(s) }
