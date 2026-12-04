// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package gremlin

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"time"
)

// Vertex is a graph vertex. Properties are present when the query returns
// them, as g.V().elementMap() does not but a vertex in Gremlin Server
// 3.5 and later with materializeProperties=all does.
type Vertex struct {
	ID         any
	Label      string
	Properties map[string][]VertexProperty
}

// Edge is a graph edge.
type Edge struct {
	ID         any
	Label      string
	InV        any
	InVLabel   string
	OutV       any
	OutVLabel  string
	Properties map[string]any
}

// VertexProperty is a vertex's property, with its own properties if it
// has any.
type VertexProperty struct {
	ID         any
	Label      string
	Value      any
	Properties map[string]any
}

// Property is an edge's or a vertex property's property.
type Property struct {
	Key   string
	Value any
}

// Path is a traversal's path: the labels of each step, and the objects.
type Path struct {
	Labels  [][]string
	Objects []any
}

// T is a token, such as id or label, as a map key in valueMap(true) or
// elementMap() results.
type T string

// Direction is a direction: OUT, IN or BOTH.
type Direction string

// RelationID is a JanusGraph edge id.
type RelationID string

// Traverser is a value with its bulk, the number of traversers it stands
// for.
type Traverser struct {
	Bulk  int64
	Value any
}

// Typed is a GraphSON value of a type this package does not decode, with
// its value decoded as far as it goes.
type Typed struct {
	Type  string
	Value any
}

// maxBulk bounds how many items a BulkSet or traverser expands to.
const maxBulk = 1 << 20

// decoder decodes GraphSON 3.0, counting what bulk sets expand to.
type decoder struct {
	expanded int
}

func (d *decoder) expand(n int64) error {
	if n < 0 || n > maxBulk-int64(d.expanded) {
		return fmt.Errorf("%w: a bulk of %d is over the limit of %d items", ErrTooLarge, n, maxBulk)
	}
	d.expanded += int(n)
	return nil
}

// decode turns JSON, parsed with UseNumber, into Go values.
func (d *decoder) decode(v any) (any, error) {
	switch x := v.(type) {
	case map[string]any:
		if t, ok := x["@type"].(string); ok && len(x) <= 2 {
			return d.typed(t, x["@value"])
		}
		out := make(map[string]any, len(x))
		for k, e := range x {
			dv, err := d.decode(e)
			if err != nil {
				return nil, err
			}
			out[k] = dv
		}
		return out, nil
	case []any:
		return d.list(x)
	case json.Number:
		if n, err := x.Int64(); err == nil {
			return n, nil
		}
		f, err := x.Float64()
		if err != nil {
			return nil, fmt.Errorf("%w: %q is not a number", ErrProtocol, x)
		}
		return f, nil
	}
	return v, nil
}

func (d *decoder) list(x []any) ([]any, error) {
	out := make([]any, len(x))
	for i, e := range x {
		dv, err := d.decode(e)
		if err != nil {
			return nil, err
		}
		out[i] = dv
	}
	return out, nil
}

func number(t string, v any) (json.Number, error) {
	n, ok := v.(json.Number)
	if !ok {
		return "", fmt.Errorf("%w: %s %v is not a number", ErrProtocol, t, v)
	}
	return n, nil
}

func integer(t string, v any, bits int) (int64, error) {
	n, err := number(t, v)
	if err != nil {
		return 0, err
	}
	i, err := strconv.ParseInt(string(n), 10, bits)
	if err != nil {
		return 0, fmt.Errorf("%w: %s %s", ErrProtocol, t, n)
	}
	return i, nil
}

func floating(t string, v any, bits int) (float64, error) {
	if s, ok := v.(string); ok {
		switch s {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		}
	}
	n, err := number(t, v)
	if err != nil {
		return 0, err
	}
	f, err := strconv.ParseFloat(string(n), bits)
	if err != nil {
		return 0, fmt.Errorf("%w: %s %s", ErrProtocol, t, n)
	}
	return f, nil
}

func (d *decoder) object(t string, v any) (map[string]any, error) {
	m, ok := v.(map[string]any)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not an object", ErrProtocol, t)
	}
	return m, nil
}

func (d *decoder) array(t string, v any) ([]any, error) {
	if v == nil {
		return nil, nil
	}
	a, ok := v.([]any)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not an array", ErrProtocol, t)
	}
	return a, nil
}

func str(v any) string {
	s, _ := v.(string)
	return s
}

func (d *decoder) typed(t string, v any) (any, error) {
	switch t {
	case "g:Int32":
		n, err := integer(t, v, 32)
		return int32(n), err
	case "g:Int64":
		return integer(t, v, 64)
	case "gx:Int16":
		n, err := integer(t, v, 16)
		return int16(n), err
	case "gx:Byte":
		n, err := integer(t, v, 8)
		return int8(n), err
	case "g:Float":
		f, err := floating(t, v, 32)
		return float32(f), err
	case "g:Double":
		return floating(t, v, 64)
	case "gx:BigInteger":
		n, err := number(t, v)
		if err != nil {
			return nil, err
		}
		b, ok := new(big.Int).SetString(string(n), 10)
		if !ok {
			return nil, fmt.Errorf("%w: %s %s", ErrProtocol, t, n)
		}
		return b, nil
	case "gx:BigDecimal":
		return number(t, v)
	case "g:Date", "g:Timestamp":
		ms, err := integer(t, v, 64)
		return time.UnixMilli(ms).UTC(), err
	case "g:UUID", "g:Class", "gx:Char":
		s, ok := v.(string)
		if !ok {
			return nil, fmt.Errorf("%w: %s is not a string", ErrProtocol, t)
		}
		return s, nil
	case "gx:ByteBuffer":
		b, err := base64.StdEncoding.DecodeString(str(v))
		if err != nil {
			return nil, fmt.Errorf("%w: %s is not base64", ErrProtocol, t)
		}
		return b, nil
	case "g:T":
		return T(str(v)), nil
	case "g:Direction":
		return Direction(str(v)), nil
	case "g:List", "g:Set":
		a, err := d.array(t, v)
		if err != nil {
			return nil, err
		}
		return d.list(a)
	case "g:Map":
		a, err := d.array(t, v)
		if err != nil {
			return nil, err
		}
		return d.mapOf(a)
	case "g:BulkSet":
		a, err := d.array(t, v)
		if err != nil || len(a)%2 != 0 {
			return nil, fmt.Errorf("%w: a bad BulkSet", ErrProtocol)
		}
		var out []any
		for i := 0; i < len(a); i += 2 {
			item, err := d.decode(a[i])
			if err != nil {
				return nil, err
			}
			bulk, err := d.decode(a[i+1])
			if err != nil {
				return nil, err
			}
			n, ok := bulk.(int64)
			if !ok {
				return nil, fmt.Errorf("%w: a BulkSet count that is not a long", ErrProtocol)
			}
			if err := d.expand(n); err != nil {
				return nil, err
			}
			for range n {
				out = append(out, item)
			}
		}
		return out, nil
	case "g:Traverser":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		bulk, err := d.decode(m["bulk"])
		if err != nil {
			return nil, err
		}
		value, err := d.decode(m["value"])
		if err != nil {
			return nil, err
		}
		n, _ := bulk.(int64)
		return Traverser{Bulk: n, Value: value}, nil
	case "g:Vertex":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		id, err := d.decode(m["id"])
		if err != nil {
			return nil, err
		}
		vx := Vertex{ID: id, Label: str(m["label"])}
		if props, ok := m["properties"].(map[string]any); ok {
			vx.Properties = make(map[string][]VertexProperty, len(props))
			for k, list := range props {
				items, ok := list.([]any)
				if !ok {
					return nil, fmt.Errorf("%w: vertex properties are not a list", ErrProtocol)
				}
				for _, item := range items {
					p, err := d.decode(item)
					if err != nil {
						return nil, err
					}
					vp, ok := p.(VertexProperty)
					if !ok {
						return nil, fmt.Errorf("%w: a vertex property of type %T", ErrProtocol, p)
					}
					vx.Properties[k] = append(vx.Properties[k], vp)
				}
			}
		}
		return vx, nil
	case "g:Edge":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		e := Edge{Label: str(m["label"]), InVLabel: str(m["inVLabel"]), OutVLabel: str(m["outVLabel"])}
		for _, f := range []struct {
			key string
			to  *any
		}{{"id", &e.ID}, {"inV", &e.InV}, {"outV", &e.OutV}} {
			if *f.to, err = d.decode(m[f.key]); err != nil {
				return nil, err
			}
		}
		if props, ok := m["properties"].(map[string]any); ok {
			e.Properties = make(map[string]any, len(props))
			for k, raw := range props {
				p, err := d.decode(raw)
				if err != nil {
					return nil, err
				}
				if pp, ok := p.(Property); ok {
					p = pp.Value
				}
				e.Properties[k] = p
			}
		}
		return e, nil
	case "g:VertexProperty":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		vp := VertexProperty{Label: str(m["label"])}
		if vp.ID, err = d.decode(m["id"]); err != nil {
			return nil, err
		}
		if vp.Value, err = d.decode(m["value"]); err != nil {
			return nil, err
		}
		if props, ok := m["properties"].(map[string]any); ok {
			vp.Properties = make(map[string]any, len(props))
			for k, raw := range props {
				p, err := d.decode(raw)
				if err != nil {
					return nil, err
				}
				if pp, ok := p.(Property); ok {
					p = pp.Value
				}
				vp.Properties[k] = p
			}
		}
		return vp, nil
	case "g:Property":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		value, err := d.decode(m["value"])
		return Property{Key: str(m["key"]), Value: value}, err
	case "g:Path":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		labels, err := d.decode(m["labels"])
		if err != nil {
			return nil, err
		}
		objects, err := d.decode(m["objects"])
		if err != nil {
			return nil, err
		}
		p := Path{}
		ls, _ := labels.([]any)
		for _, l := range ls {
			set, _ := l.([]any)
			names := make([]string, 0, len(set))
			for _, n := range set {
				names = append(names, str(n))
			}
			p.Labels = append(p.Labels, names)
		}
		p.Objects, _ = objects.([]any)
		return p, nil
	case "janusgraph:RelationIdentifier":
		m, err := d.object(t, v)
		if err != nil {
			return nil, err
		}
		return RelationID(str(m["relationId"])), nil
	}
	value, err := d.decode(v)
	if err != nil {
		return nil, err
	}
	return Typed{Type: t, Value: value}, nil
}

// mapOf decodes a g:Map's alternating keys and values. A key Go cannot
// compare, such as a list or a vertex, becomes a pointer to it.
func (d *decoder) mapOf(a []any) (map[any]any, error) {
	if len(a)%2 != 0 {
		return nil, fmt.Errorf("%w: a map with an odd number of entries", ErrProtocol)
	}
	m := make(map[any]any, len(a)/2)
	for i := 0; i < len(a); i += 2 {
		k, err := d.decode(a[i])
		if err != nil {
			return nil, err
		}
		v, err := d.decode(a[i+1])
		if err != nil {
			return nil, err
		}
		if k != nil && !hashable(reflect.ValueOf(k)) {
			p := reflect.New(reflect.TypeOf(k))
			p.Elem().Set(reflect.ValueOf(k))
			k = p.Interface()
		} else if f, ok := k.(float64); ok && f != f {
			// NaN is never equal to itself, so it could never be looked up.
			k = "NaN"
		}
		m[k] = v
	}
	return m, nil
}

// hashable reports whether v can be a map key: a struct with an
// interface field holding a list, say, is comparable as a type but
// panics as a key.
func hashable(v reflect.Value) bool {
	switch v.Kind() {
	case reflect.Slice, reflect.Map, reflect.Func:
		return false
	case reflect.Interface:
		return v.IsNil() || hashable(v.Elem())
	case reflect.Struct:
		for i := range v.NumField() {
			if !hashable(v.Field(i)) {
				return false
			}
		}
	case reflect.Array:
		for i := range v.Len() {
			if !hashable(v.Index(i)) {
				return false
			}
		}
	}
	return true
}

func typedValue(t string, v any) map[string]any {
	return map[string]any{"@type": t, "@value": v}
}

func floatValue(f float64) any {
	switch {
	case math.IsNaN(f):
		return "NaN"
	case math.IsInf(f, 1):
		return "Infinity"
	case math.IsInf(f, -1):
		return "-Infinity"
	}
	return f
}

// encode turns a Go value into GraphSON 3.0 for a binding.
func encode(v any, depth int) (any, error) {
	if depth > 100 {
		return nil, errors.New("nested too deeply")
	}
	switch x := v.(type) {
	case nil, bool, string:
		return x, nil
	case int:
		return typedValue("g:Int64", x), nil
	case int64:
		return typedValue("g:Int64", x), nil
	case int32:
		return typedValue("g:Int32", x), nil
	case int16:
		return typedValue("gx:Int16", x), nil
	case int8:
		return typedValue("gx:Byte", x), nil
	case uint8:
		return typedValue("g:Int32", x), nil
	case uint16:
		return typedValue("g:Int32", x), nil
	case uint32:
		return typedValue("g:Int64", x), nil
	case uint, uint64:
		n := reflect.ValueOf(x).Uint()
		if n > math.MaxInt64 {
			return typedValue("gx:BigInteger", json.Number(strconv.FormatUint(n, 10))), nil
		}
		return typedValue("g:Int64", n), nil
	case float64:
		return typedValue("g:Double", floatValue(x)), nil
	case float32:
		return typedValue("g:Float", floatValue(float64(x))), nil
	case *big.Int:
		if x == nil {
			return nil, nil
		}
		return typedValue("gx:BigInteger", json.Number(x.String())), nil
	case json.Number:
		if _, err := x.Int64(); err == nil {
			return typedValue("g:Int64", x), nil
		}
		return typedValue("g:Double", x), nil
	case time.Time:
		return typedValue("g:Date", x.UnixMilli()), nil
	case []byte:
		if x == nil {
			return nil, nil
		}
		return typedValue("gx:ByteBuffer", base64.StdEncoding.EncodeToString(x)), nil
	case T:
		return typedValue("g:T", string(x)), nil
	case Direction:
		return typedValue("g:Direction", string(x)), nil
	case RelationID:
		return typedValue("janusgraph:RelationIdentifier", map[string]any{"relationId": string(x)}), nil
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		out := make([]any, rv.Len())
		for i := range out {
			e, err := encode(rv.Index(i).Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			out[i] = e
		}
		return typedValue("g:List", out), nil
	case reflect.Map:
		out := make([]any, 0, 2*rv.Len())
		it := rv.MapRange()
		for it.Next() {
			k, err := encode(it.Key().Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			e, err := encode(it.Value().Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			out = append(out, k, e)
		}
		return typedValue("g:Map", out), nil
	case reflect.Pointer:
		if rv.IsNil() {
			return nil, nil
		}
		return encode(rv.Elem().Interface(), depth+1)
	}
	return nil, fmt.Errorf("cannot send a %T", v)
}
