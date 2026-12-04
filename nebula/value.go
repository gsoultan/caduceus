// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package nebula

import (
	"errors"
	"fmt"
	"math"
	"reflect"
	"time"

	"github.com/gsoultan/caduceus/internal/thrift"
)

// Null is a NULL with a reason other than plain NULL.
type Null int32

// The reasons for a NULL.
const (
	NullNaN        Null = 1
	NullBadData    Null = 2
	NullBadType    Null = 3
	NullOverflow   Null = 4
	NullUnknown    Null = 5
	NullDivByZero  Null = 6
	NullOutOfRange Null = 7
)

func (n Null) String() string {
	switch n {
	case NullNaN:
		return "NaN"
	case NullBadData:
		return "BAD_DATA"
	case NullBadType:
		return "BAD_TYPE"
	case NullOverflow:
		return "ERR_OVERFLOW"
	case NullUnknown:
		return "UNKNOWN_PROP"
	case NullDivByZero:
		return "DIV_BY_ZERO"
	case NullOutOfRange:
		return "OUT_OF_RANGE"
	}
	return fmt.Sprintf("NULL(%d)", int32(n))
}

// Date is a DATE.
type Date struct {
	Year       int
	Month, Day int
}

// Time is a TIME, in UTC.
type Time struct {
	Hour, Minute, Second int
	Microsecond          int
}

// Duration is a DURATION: months, which vary in length, then seconds and
// microseconds.
type Duration struct {
	Months       int32
	Seconds      int64
	Microseconds int32
}

// Tag is one of a vertex's tags, with its properties.
type Tag struct {
	Name  string
	Props map[string]any
}

// Vertex is a vertex: its id, a string or an int64 as the space has them,
// and its tags.
type Vertex struct {
	ID   any
	Tags []Tag
}

// Edge is an edge. Type is positive for an outgoing edge and negative for
// an incoming one, as the traversal met it.
type Edge struct {
	Src, Dst any
	Type     int32
	Name     string
	Ranking  int64
	Props    map[string]any
}

// Step is one step of a path.
type Step struct {
	Dst     Vertex
	Type    int32
	Name    string
	Ranking int64
	Props   map[string]any
}

// Path is a path: where it starts, and its steps.
type Path struct {
	Src   Vertex
	Steps []Step
}

// Coordinate is a point's longitude (X) and latitude (Y).
type Coordinate struct{ X, Y float64 }

// Geography is a GEOGRAPHY value: one of a point, a line string or a
// polygon.
type Geography struct {
	Point      *Coordinate
	LineString []Coordinate
	Polygon    [][]Coordinate
}

type decoder struct{ depth int }

const maxDepth = 64

func (d *decoder) value(v thrift.Fields) (any, error) {
	d.depth++
	defer func() { d.depth-- }()
	if d.depth > maxDepth {
		return nil, fmt.Errorf("%w: values nested too deeply", thrift.ErrProtocol)
	}
	for id, f := range v {
		switch id {
		case 1:
			n, _ := v.Int(1)
			if n == 0 {
				return nil, nil
			}
			return Null(n), nil
		case 2:
			return v.Bool(2), nil
		case 3:
			n, _ := v.Int(3)
			return n, nil
		case 4:
			x, _ := f.(float64)
			return x, nil
		case 5:
			return v.Str(5), nil
		case 6:
			s := v.Struct(6)
			return Date{Year: num(s, 1), Month: num(s, 2), Day: num(s, 3)}, nil
		case 7:
			s := v.Struct(7)
			return Time{Hour: num(s, 1), Minute: num(s, 2), Second: num(s, 3), Microsecond: num(s, 4)}, nil
		case 8:
			s := v.Struct(8)
			return time.Date(num(s, 1), time.Month(num(s, 2)), num(s, 3), num(s, 4), num(s, 5), num(s, 6), num(s, 7)*1000, time.UTC), nil
		case 9:
			return d.vertex(v.Struct(9))
		case 10:
			return d.edge(v.Struct(10))
		case 11:
			return d.path(v.Struct(11))
		case 12, 14:
			items, _ := v.Struct(id)[1].([]thrift.Fields)
			return d.list(items)
		case 13:
			return d.props(v.Struct(13)[1])
		case 15:
			return d.dataSet(v.Struct(15))
		case 16:
			return geography(v.Struct(16))
		case 17:
			s := v.Struct(17)
			sec, _ := s.Int(1)
			return Duration{Seconds: sec, Microseconds: int32(num(s, 2)), Months: int32(num(s, 3))}, nil
		}
	}
	// An empty union, or one of a kind newer than this package: as NULL.
	return nil, nil
}

func num(f thrift.Fields, id int16) int {
	n, _ := f.Int(id)
	return int(n)
}

func (d *decoder) list(items []thrift.Fields) ([]any, error) {
	out := make([]any, len(items))
	for i, item := range items {
		v, err := d.value(item)
		if err != nil {
			return nil, err
		}
		out[i] = v
	}
	return out, nil
}

func (d *decoder) props(m any) (map[string]any, error) {
	mv, _ := m.(thrift.MapValue)
	out := make(map[string]any, len(mv.Keys))
	for i, k := range mv.Keys {
		kb, _ := k.([]byte)
		f, _ := mv.Values[i].(thrift.Fields)
		v, err := d.value(f)
		if err != nil {
			return nil, err
		}
		out[string(kb)] = v
	}
	return out, nil
}

func (d *decoder) vertex(s thrift.Fields) (Vertex, error) {
	var vx Vertex
	if s == nil {
		return vx, fmt.Errorf("%w: an empty vertex", thrift.ErrProtocol)
	}
	id, err := d.value(s.Struct(1))
	if err != nil {
		return vx, err
	}
	vx.ID = id
	tags, _ := s[2].([]thrift.Fields)
	for _, t := range tags {
		props, err := d.props(t[2])
		if err != nil {
			return vx, err
		}
		vx.Tags = append(vx.Tags, Tag{Name: t.Str(1), Props: props})
	}
	return vx, nil
}

func (d *decoder) edge(s thrift.Fields) (Edge, error) {
	var e Edge
	if s == nil {
		return e, fmt.Errorf("%w: an empty edge", thrift.ErrProtocol)
	}
	var err error
	if e.Src, err = d.value(s.Struct(1)); err != nil {
		return e, err
	}
	if e.Dst, err = d.value(s.Struct(2)); err != nil {
		return e, err
	}
	e.Type = int32(num(s, 3))
	e.Name = s.Str(4)
	e.Ranking, _ = s.Int(5)
	e.Props, err = d.props(s[6])
	return e, err
}

func (d *decoder) path(s thrift.Fields) (Path, error) {
	var p Path
	if s == nil {
		return p, fmt.Errorf("%w: an empty path", thrift.ErrProtocol)
	}
	src, err := d.vertex(s.Struct(1))
	if err != nil {
		return p, err
	}
	p.Src = src
	steps, _ := s[2].([]thrift.Fields)
	for _, st := range steps {
		dst, err := d.vertex(st.Struct(1))
		if err != nil {
			return p, err
		}
		props, err := d.props(st[5])
		if err != nil {
			return p, err
		}
		rank, _ := st.Int(4)
		p.Steps = append(p.Steps, Step{Dst: dst, Type: int32(num(st, 2)), Name: st.Str(3), Ranking: rank, Props: props})
	}
	return p, nil
}

func (d *decoder) dataSet(s thrift.Fields) (*ResultSet, error) {
	rs := &ResultSet{}
	names, _ := s[1].([][]byte)
	for _, n := range names {
		rs.Columns = append(rs.Columns, string(n))
	}
	rows, _ := s[2].([]thrift.Fields)
	rs.Rows = make([][]any, 0, len(rows))
	for _, r := range rows {
		vals, _ := r[1].([]thrift.Fields)
		if len(vals) != len(rs.Columns) {
			return nil, fmt.Errorf("%w: a row of %d values for %d columns", thrift.ErrProtocol, len(vals), len(rs.Columns))
		}
		row, err := d.list(vals)
		if err != nil {
			return nil, err
		}
		rs.Rows = append(rs.Rows, row)
	}
	return rs, nil
}

func coordinate(f thrift.Fields) Coordinate {
	x, _ := f[1].(float64)
	y, _ := f[2].(float64)
	return Coordinate{X: x, Y: y}
}

func coordinates(v any) []Coordinate {
	list, _ := v.([]thrift.Fields)
	out := make([]Coordinate, len(list))
	for i, c := range list {
		out[i] = coordinate(c)
	}
	return out
}

func geography(s thrift.Fields) (Geography, error) {
	var g Geography
	switch {
	case s.Struct(1) != nil:
		c := coordinate(s.Struct(1).Struct(1))
		g.Point = &c
	case s.Struct(2) != nil:
		g.LineString = coordinates(s.Struct(2)[1])
	case s.Struct(3) != nil:
		rings, _ := s.Struct(3)[1].([]any)
		for _, r := range rings {
			g.Polygon = append(g.Polygon, coordinates(r))
		}
	default:
		return g, fmt.Errorf("%w: an empty geography", thrift.ErrProtocol)
	}
	return g, nil
}

// encodeValue returns a function that writes v as a Value union.
func encodeValue(v any, depth int) (func(w *thrift.Writer), error) {
	if depth > 64 {
		return nil, errors.New("nested too deeply")
	}
	field := func(typ byte, id int16, write func(w *thrift.Writer)) func(w *thrift.Writer) {
		return func(w *thrift.Writer) {
			w.Field(typ, id)
			write(w)
			w.FieldStop()
		}
	}
	i64 := func(n int64) func(w *thrift.Writer) {
		return field(thrift.I64, 3, func(w *thrift.Writer) { w.I64(n) })
	}
	switch x := v.(type) {
	case nil:
		return field(thrift.I32, 1, func(w *thrift.Writer) { w.I32(0) }), nil
	case Null:
		return field(thrift.I32, 1, func(w *thrift.Writer) { w.I32(int32(x)) }), nil
	case bool:
		return field(thrift.Bool, 2, func(w *thrift.Writer) { w.Bool(x) }), nil
	case int:
		return i64(int64(x)), nil
	case int8:
		return i64(int64(x)), nil
	case int16:
		return i64(int64(x)), nil
	case int32:
		return i64(int64(x)), nil
	case int64:
		return i64(x), nil
	case uint8:
		return i64(int64(x)), nil
	case uint16:
		return i64(int64(x)), nil
	case uint32:
		return i64(int64(x)), nil
	case uint, uint64:
		n := reflect.ValueOf(x).Uint()
		if n > math.MaxInt64 {
			return nil, fmt.Errorf("%d overflows an int64", n)
		}
		return i64(int64(n)), nil
	case float32:
		return field(thrift.Double, 4, func(w *thrift.Writer) { w.Double(float64(x)) }), nil
	case float64:
		return field(thrift.Double, 4, func(w *thrift.Writer) { w.Double(x) }), nil
	case string:
		return field(thrift.String, 5, func(w *thrift.Writer) { w.String(x) }), nil
	case []byte:
		return field(thrift.String, 5, func(w *thrift.Writer) { w.Binary(x) }), nil
	case Date:
		return field(thrift.Struct, 6, func(w *thrift.Writer) {
			w.Field(thrift.I16, 1)
			w.I16(int16(x.Year))
			w.Field(thrift.Byte, 2)
			w.Byte(int8(x.Month))
			w.Field(thrift.Byte, 3)
			w.Byte(int8(x.Day))
			w.FieldStop()
		}), nil
	case Time:
		return field(thrift.Struct, 7, func(w *thrift.Writer) {
			w.Field(thrift.Byte, 1)
			w.Byte(int8(x.Hour))
			w.Field(thrift.Byte, 2)
			w.Byte(int8(x.Minute))
			w.Field(thrift.Byte, 3)
			w.Byte(int8(x.Second))
			w.Field(thrift.I32, 4)
			w.I32(int32(x.Microsecond))
			w.FieldStop()
		}), nil
	case time.Time:
		t := x.UTC()
		if t.Year() < math.MinInt16 || t.Year() > math.MaxInt16 {
			return nil, fmt.Errorf("year %d is out of range", t.Year())
		}
		return field(thrift.Struct, 8, func(w *thrift.Writer) {
			w.Field(thrift.I16, 1)
			w.I16(int16(t.Year()))
			for i, n := range []int{int(t.Month()), t.Day(), t.Hour(), t.Minute(), t.Second()} {
				w.Field(thrift.Byte, int16(i+2))
				w.Byte(int8(n))
			}
			w.Field(thrift.I32, 7)
			w.I32(int32(t.Nanosecond() / 1000))
			w.FieldStop()
		}), nil
	case Duration:
		return field(thrift.Struct, 17, func(w *thrift.Writer) {
			w.Field(thrift.I64, 1)
			w.I64(x.Seconds)
			w.Field(thrift.I32, 2)
			w.I32(x.Microseconds)
			w.Field(thrift.I32, 3)
			w.I32(x.Months)
			w.FieldStop()
		}), nil
	}
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Slice, reflect.Array:
		items := make([]func(w *thrift.Writer), rv.Len())
		for i := range items {
			e, err := encodeValue(rv.Index(i).Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			items[i] = e
		}
		return field(thrift.Struct, 12, func(w *thrift.Writer) {
			w.Field(thrift.List, 1)
			w.ListBegin(thrift.Struct, len(items))
			for _, e := range items {
				e(w)
			}
			w.FieldStop()
		}), nil
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return nil, fmt.Errorf("a map's keys must be strings, not %s", rv.Type().Key())
		}
		keys := make([]string, 0, rv.Len())
		vals := make([]func(w *thrift.Writer), 0, rv.Len())
		it := rv.MapRange()
		for it.Next() {
			e, err := encodeValue(it.Value().Interface(), depth+1)
			if err != nil {
				return nil, err
			}
			keys = append(keys, it.Key().String())
			vals = append(vals, e)
		}
		return field(thrift.Struct, 13, func(w *thrift.Writer) {
			w.Field(thrift.Map, 1)
			w.MapBegin(thrift.String, thrift.Struct, len(keys))
			for i, k := range keys {
				w.String(k)
				vals[i](w)
			}
			w.FieldStop()
		}), nil
	case reflect.Pointer:
		if rv.IsNil() {
			return encodeValue(nil, depth+1)
		}
		return encodeValue(rv.Elem().Interface(), depth+1)
	}
	return nil, fmt.Errorf("cannot send a %T", v)
}
