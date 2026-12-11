// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"reflect"
	"sort"
	"time"

	"github.com/gsoultan/caduceus/internal/intern"
)

// PackStream markers.
const (
	markerNull    = 0xC0
	markerFloat   = 0xC1
	markerFalse   = 0xC2
	markerTrue    = 0xC3
	markerInt8    = 0xC8
	markerInt16   = 0xC9
	markerInt32   = 0xCA
	markerInt64   = 0xCB
	markerBytes8  = 0xCC
	markerBytes16 = 0xCD
	markerBytes32 = 0xCE
	markerString8 = 0xD0
	markerStr16   = 0xD1
	markerStr32   = 0xD2
	markerList8   = 0xD4
	markerList16  = 0xD5
	markerList32  = 0xD6
	markerMap8    = 0xD8
	markerMap16   = 0xD9
	markerMap32   = 0xDA
)

// Structure tags of the values Bolt carries.
const (
	tagNode               = 'N'
	tagRelationship       = 'R'
	tagUnboundRel         = 'r'
	tagPath               = 'P'
	tagDate               = 'D'
	tagTime               = 'T'
	tagLocalTime          = 't'
	tagDateTime           = 'I' // Bolt 5, and 4.4 with the utc patch
	tagDateTimeZoneID     = 'i'
	tagLegacyDateTime     = 'F' // Bolt 4.4 without the utc patch
	tagLegacyDateTimeZone = 'f'
	tagLocalDateTime      = 'd'
	tagDuration           = 'E'
	tagPoint2D            = 'X'
	tagPoint3D            = 'Y'
)

// ErrMalformed is a message from the server that is not valid PackStream, or
// a structure that does not have the fields its tag says it has.
var ErrMalformed = errors.New("neo4j: malformed PackStream")

// ErrUnsupportedValue is a parameter of a Go type there is no PackStream
// form for, such as a struct or a channel.
var ErrUnsupportedValue = errors.New("neo4j: unsupported parameter type")

// maxDepth bounds how deeply lists and maps nest in what is decoded, so a
// hostile server cannot exhaust the stack.
const maxDepth = 64

// packer appends PackStream to a buffer.
type packer struct {
	buf []byte
	// utc is whether date-times go as Bolt 5's UTC structures.
	utc bool
}

func (p *packer) null() { p.buf = append(p.buf, markerNull) }

func (p *packer) bool(v bool) {
	if v {
		p.buf = append(p.buf, markerTrue)
	} else {
		p.buf = append(p.buf, markerFalse)
	}
}

func (p *packer) int(v int64) {
	switch {
	case v >= -16 && v <= 127:
		p.buf = append(p.buf, byte(int8(v)))
	case v >= math.MinInt8 && v <= math.MaxInt8:
		p.buf = append(p.buf, markerInt8, byte(int8(v)))
	case v >= math.MinInt16 && v <= math.MaxInt16:
		p.buf = binary.BigEndian.AppendUint16(append(p.buf, markerInt16), uint16(int16(v)))
	case v >= math.MinInt32 && v <= math.MaxInt32:
		p.buf = binary.BigEndian.AppendUint32(append(p.buf, markerInt32), uint32(int32(v)))
	default:
		p.buf = binary.BigEndian.AppendUint64(append(p.buf, markerInt64), uint64(v))
	}
}

func (p *packer) float(v float64) {
	p.buf = binary.BigEndian.AppendUint64(append(p.buf, markerFloat), math.Float64bits(v))
}

func (p *packer) header(n int, tiny, m8, m16, m32 byte) {
	switch {
	case tiny != 0 && n < 16:
		p.buf = append(p.buf, tiny|byte(n))
	case n <= math.MaxUint8:
		p.buf = append(p.buf, m8, byte(n))
	case n <= math.MaxUint16:
		p.buf = binary.BigEndian.AppendUint16(append(p.buf, m16), uint16(n))
	default:
		p.buf = binary.BigEndian.AppendUint32(append(p.buf, m32), uint32(n))
	}
}

func (p *packer) string(s string) {
	p.header(len(s), 0x80, markerString8, markerStr16, markerStr32)
	p.buf = append(p.buf, s...)
}

func (p *packer) bytes(b []byte) {
	p.header(len(b), 0, markerBytes8, markerBytes16, markerBytes32)
	p.buf = append(p.buf, b...)
}

func (p *packer) listHeader(n int) { p.header(n, 0x90, markerList8, markerList16, markerList32) }
func (p *packer) mapHeader(n int)  { p.header(n, 0xA0, markerMap8, markerMap16, markerMap32) }

func (p *packer) structHeader(fields int, tag byte) {
	p.buf = append(p.buf, 0xB0|byte(fields), tag)
}

func (p *packer) stringList(list []string) {
	p.listHeader(len(list))
	for _, s := range list {
		p.string(s)
	}
}

// stringMap writes a map with its keys in order, so the same map is always
// the same bytes.
func (p *packer) anyMap(m map[string]any) error {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	p.mapHeader(len(keys))
	for _, k := range keys {
		p.string(k)
		if err := p.value(m[k], 0); err != nil {
			return fmt.Errorf("%w (in key %q)", err, k)
		}
	}
	return nil
}

// value writes a parameter.
func (p *packer) value(v any, depth int) error {
	if depth > maxDepth {
		return fmt.Errorf("%w: nested more than %d deep", ErrUnsupportedValue, maxDepth)
	}
	switch v := v.(type) {
	case nil:
		p.null()
	case bool:
		p.bool(v)
	case int:
		p.int(int64(v))
	case int8:
		p.int(int64(v))
	case int16:
		p.int(int64(v))
	case int32:
		p.int(int64(v))
	case int64:
		p.int(v)
	case uint8:
		p.int(int64(v))
	case uint16:
		p.int(int64(v))
	case uint32:
		p.int(int64(v))
	case uint:
		if uint64(v) > math.MaxInt64 {
			return fmt.Errorf("%w: %d overflows an int64", ErrUnsupportedValue, v)
		}
		p.int(int64(v))
	case uint64:
		if v > math.MaxInt64 {
			return fmt.Errorf("%w: %d overflows an int64", ErrUnsupportedValue, v)
		}
		p.int(int64(v))
	case float64:
		p.float(v)
	case float32:
		p.float(float64(v))
	case string:
		p.string(v)
	case []byte:
		if v == nil {
			p.null()
		} else {
			p.bytes(v)
		}
	case []any:
		p.listHeader(len(v))
		for _, e := range v {
			if err := p.value(e, depth+1); err != nil {
				return err
			}
		}
	case []string:
		p.stringList(v)
	case []int64:
		p.listHeader(len(v))
		for _, e := range v {
			p.int(e)
		}
	case []float64:
		p.listHeader(len(v))
		for _, e := range v {
			p.float(e)
		}
	case []float32:
		p.listHeader(len(v))
		for _, e := range v {
			p.float(float64(e))
		}
	case map[string]any:
		if v == nil {
			p.null()
			return nil
		}
		keys := make([]string, 0, len(v))
		for k := range v {
			keys = append(keys, k)
		}
		sort.Strings(keys)
		p.mapHeader(len(keys))
		for _, k := range keys {
			p.string(k)
			if err := p.value(v[k], depth+1); err != nil {
				return err
			}
		}
	case time.Time:
		p.dateTime(v)
	case *time.Time:
		if v == nil {
			p.null()
		} else {
			p.dateTime(*v)
		}
	case time.Duration:
		secs, nanos := int64(v/time.Second), int64(v%time.Second)
		if nanos < 0 {
			secs, nanos = secs-1, nanos+int64(time.Second)
		}
		p.structHeader(4, tagDuration)
		p.int(0)
		p.int(0)
		p.int(secs)
		p.int(nanos)
	case Date:
		p.structHeader(1, tagDate)
		p.int(v.days())
	case LocalTime:
		if v < 0 || time.Duration(v) >= 24*time.Hour {
			return fmt.Errorf("%w: LocalTime %v is not within a day", ErrUnsupportedValue, time.Duration(v))
		}
		p.structHeader(1, tagLocalTime)
		p.int(int64(v))
	case OffsetTime:
		if v.Time < 0 || time.Duration(v.Time) >= 24*time.Hour {
			return fmt.Errorf("%w: OffsetTime %v is not within a day", ErrUnsupportedValue, time.Duration(v.Time))
		}
		p.structHeader(2, tagTime)
		p.int(int64(v.Time))
		p.int(int64(v.Offset / time.Second))
	case LocalDateTime:
		t := v.Time
		p.structHeader(2, tagLocalDateTime)
		sec, nsec := wallSeconds(t)
		p.int(sec)
		p.int(nsec)
	case Duration:
		p.structHeader(4, tagDuration)
		p.int(v.Months)
		p.int(v.Days)
		p.int(v.Seconds)
		p.int(int64(v.Nanos))
	case Point2D:
		p.structHeader(3, tagPoint2D)
		p.int(int64(v.SRID))
		p.float(v.X)
		p.float(v.Y)
	case Point3D:
		p.structHeader(4, tagPoint3D)
		p.int(int64(v.SRID))
		p.float(v.X)
		p.float(v.Y)
		p.float(v.Z)
	case Node, Relationship, Path, *Node, *Relationship, *Path:
		return fmt.Errorf("%w: %T cannot be sent; match it by its ElementID", ErrUnsupportedValue, v)
	default:
		return p.reflectValue(v, depth)
	}
	return nil
}

// reflectValue writes what is not one of the types above but is a slice,
// an array or a map keyed by strings, or a pointer to a value, or a defined
// type over a basic one.
func (p *packer) reflectValue(v any, depth int) error {
	rv := reflect.ValueOf(v)
	switch rv.Kind() {
	case reflect.Pointer:
		if rv.IsNil() {
			p.null()
			return nil
		}
		return p.value(rv.Elem().Interface(), depth+1)
	case reflect.Slice:
		if rv.IsNil() {
			p.null()
			return nil
		}
		fallthrough
	case reflect.Array:
		if rv.Type().Elem().Kind() == reflect.Uint8 {
			b := make([]byte, rv.Len())
			reflect.Copy(reflect.ValueOf(b), rv)
			p.bytes(b)
			return nil
		}
		p.listHeader(rv.Len())
		for i := range rv.Len() {
			if err := p.value(rv.Index(i).Interface(), depth+1); err != nil {
				return err
			}
		}
		return nil
	case reflect.Map:
		if rv.Type().Key().Kind() != reflect.String {
			return fmt.Errorf("%w: %T: a map's keys must be strings", ErrUnsupportedValue, v)
		}
		if rv.IsNil() {
			p.null()
			return nil
		}
		keys := rv.MapKeys()
		sort.Slice(keys, func(i, j int) bool { return keys[i].String() < keys[j].String() })
		p.mapHeader(len(keys))
		for _, k := range keys {
			p.string(k.String())
			if err := p.value(rv.MapIndex(k).Interface(), depth+1); err != nil {
				return err
			}
		}
		return nil
	case reflect.Bool:
		p.bool(rv.Bool())
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		p.int(rv.Int())
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		u := rv.Uint()
		if u > math.MaxInt64 {
			return fmt.Errorf("%w: %d overflows an int64", ErrUnsupportedValue, u)
		}
		p.int(int64(u))
		return nil
	case reflect.Float32, reflect.Float64:
		p.float(rv.Float())
		return nil
	case reflect.String:
		p.string(rv.String())
		return nil
	}
	return fmt.Errorf("%w: %T", ErrUnsupportedValue, v)
}

// dateTime writes a time.Time with its zone: by name when it has a named
// location, by offset otherwise.
func (p *packer) dateTime(t time.Time) {
	name, offset := t.Zone()
	loc := t.Location()
	named := loc != time.UTC && loc != time.Local && loc.String() != "" && name != "" && loc.String() != name && isZoneName(loc.String())
	if p.utc {
		if named {
			p.structHeader(3, tagDateTimeZoneID)
			p.int(t.Unix())
			p.int(int64(t.Nanosecond()))
			p.string(loc.String())
			return
		}
		p.structHeader(3, tagDateTime)
		p.int(t.Unix())
		p.int(int64(t.Nanosecond()))
		p.int(int64(offset))
		return
	}
	sec, nsec := wallSeconds(t)
	if named {
		p.structHeader(3, tagLegacyDateTimeZone)
		p.int(sec)
		p.int(nsec)
		p.string(loc.String())
		return
	}
	p.structHeader(3, tagLegacyDateTime)
	p.int(sec)
	p.int(nsec)
	p.int(int64(offset))
}

// isZoneName reports whether a location's name is an IANA name such as
// Europe/Berlin, and not one of FixedZone's.
func isZoneName(name string) bool {
	for i := range len(name) {
		if name[i] == '/' {
			return true
		}
	}
	return false
}

// wallSeconds is a time's wall clock as seconds and nanoseconds since the
// epoch, as if it were UTC.
func wallSeconds(t time.Time) (int64, int64) {
	_, offset := t.Zone()
	return t.Unix() + int64(offset), int64(t.Nanosecond())
}

// unpacker reads PackStream from a message.
type unpacker struct {
	buf []byte
	pos int
	// names, if set, interns map keys and node labels, which repeat from
	// one record to the next.
	names *intern.Table
}

func (u *unpacker) fail() error {
	return fmt.Errorf("%w at byte %d", ErrMalformed, u.pos)
}

func (u *unpacker) need(n int) ([]byte, error) {
	if n < 0 || len(u.buf)-u.pos < n {
		return nil, u.fail()
	}
	b := u.buf[u.pos : u.pos+n]
	u.pos += n
	return b, nil
}

func (u *unpacker) byte() (byte, error) {
	if u.pos >= len(u.buf) {
		return 0, u.fail()
	}
	b := u.buf[u.pos]
	u.pos++
	return b, nil
}

func (u *unpacker) length(marker, m8, m16, m32 byte) (int, error) {
	var b []byte
	var err error
	switch marker {
	case m8:
		b, err = u.need(1)
		if err != nil {
			return 0, err
		}
		return int(b[0]), nil
	case m16:
		b, err = u.need(2)
		if err != nil {
			return 0, err
		}
		return int(binary.BigEndian.Uint16(b)), nil
	case m32:
		b, err = u.need(4)
		if err != nil {
			return 0, err
		}
		n := binary.BigEndian.Uint32(b)
		// Every element takes at least a byte, so a count beyond what is
		// left cannot be right, and would otherwise size an allocation.
		if int64(n) > int64(len(u.buf)-u.pos) {
			return 0, u.fail()
		}
		return int(n), nil
	}
	return 0, u.fail()
}

// structHeader reads a structure's marker and tag.
func (u *unpacker) structHeader() (fields int, tag byte, err error) {
	marker, err := u.byte()
	if err != nil {
		return 0, 0, err
	}
	if marker&0xF0 != 0xB0 {
		return 0, 0, u.fail()
	}
	tag, err = u.byte()
	return int(marker & 0x0F), tag, err
}

// value reads any value.
func (u *unpacker) value(depth int) (any, error) {
	if depth > maxDepth {
		return nil, u.fail()
	}
	marker, err := u.byte()
	if err != nil {
		return nil, err
	}
	switch {
	case marker < 0x80:
		return int64(marker), nil
	case marker >= 0xF0:
		return int64(int8(marker)), nil
	case marker&0xF0 == 0x80:
		b, err := u.need(int(marker & 0x0F))
		return string(b), err
	case marker&0xF0 == 0x90:
		return u.list(int(marker&0x0F), depth)
	case marker&0xF0 == 0xA0:
		return u.mapBody(int(marker&0x0F), depth)
	case marker&0xF0 == 0xB0:
		tag, err := u.byte()
		if err != nil {
			return nil, err
		}
		return u.structure(int(marker&0x0F), tag, depth)
	}
	switch marker {
	case markerNull:
		return nil, nil
	case markerTrue:
		return true, nil
	case markerFalse:
		return false, nil
	case markerFloat:
		b, err := u.need(8)
		if err != nil {
			return nil, err
		}
		return math.Float64frombits(binary.BigEndian.Uint64(b)), nil
	case markerInt8:
		b, err := u.need(1)
		if err != nil {
			return nil, err
		}
		return int64(int8(b[0])), nil
	case markerInt16:
		b, err := u.need(2)
		if err != nil {
			return nil, err
		}
		return int64(int16(binary.BigEndian.Uint16(b))), nil
	case markerInt32:
		b, err := u.need(4)
		if err != nil {
			return nil, err
		}
		return int64(int32(binary.BigEndian.Uint32(b))), nil
	case markerInt64:
		b, err := u.need(8)
		if err != nil {
			return nil, err
		}
		return int64(binary.BigEndian.Uint64(b)), nil
	case markerBytes8, markerBytes16, markerBytes32:
		n, err := u.length(marker, markerBytes8, markerBytes16, markerBytes32)
		if err != nil {
			return nil, err
		}
		b, err := u.need(n)
		if err != nil {
			return nil, err
		}
		return append([]byte(nil), b...), nil
	case markerString8, markerStr16, markerStr32:
		n, err := u.length(marker, markerString8, markerStr16, markerStr32)
		if err != nil {
			return nil, err
		}
		b, err := u.need(n)
		return string(b), err
	case markerList8, markerList16, markerList32:
		n, err := u.length(marker, markerList8, markerList16, markerList32)
		if err != nil {
			return nil, err
		}
		return u.list(n, depth)
	case markerMap8, markerMap16, markerMap32:
		n, err := u.length(marker, markerMap8, markerMap16, markerMap32)
		if err != nil {
			return nil, err
		}
		return u.mapBody(n, depth)
	}
	return nil, u.fail()
}

func (u *unpacker) list(n, depth int) ([]any, error) {
	if n > len(u.buf)-u.pos {
		return nil, u.fail()
	}
	list := make([]any, n)
	for i := range list {
		v, err := u.value(depth + 1)
		if err != nil {
			return nil, err
		}
		list[i] = v
	}
	return list, nil
}

func (u *unpacker) mapBody(n, depth int) (map[string]any, error) {
	if n > (len(u.buf)-u.pos)/2 {
		return nil, u.fail()
	}
	m := make(map[string]any, n)
	for range n {
		key, err := u.key()
		if err != nil {
			return nil, err
		}
		v, err := u.value(depth + 1)
		if err != nil {
			return nil, err
		}
		m[key] = v
	}
	return m, nil
}

// key reads a map key, which must be a string, without boxing it.
func (u *unpacker) key() (string, error) {
	marker, err := u.byte()
	if err != nil {
		return "", err
	}
	n := int(marker & 0x0F)
	if marker&0xF0 != 0x80 {
		if n, err = u.length(marker, markerString8, markerStr16, markerStr32); err != nil {
			return "", err
		}
	}
	b, err := u.need(n)
	if err != nil {
		return "", err
	}
	return u.name(b), nil
}

// name is b as a string, interned when the unpacker has a table.
func (u *unpacker) name(b []byte) string {
	if u.names != nil {
		return u.names.String(b)
	}
	return string(b)
}

// int reads an integer without boxing it.
func (u *unpacker) int() (int64, error) {
	marker, err := u.byte()
	if err != nil {
		return 0, err
	}
	switch {
	case marker < 0x80:
		return int64(marker), nil
	case marker >= 0xF0:
		return int64(int8(marker)), nil
	}
	var size int
	switch marker {
	case markerInt8:
		size = 1
	case markerInt16:
		size = 2
	case markerInt32:
		size = 4
	case markerInt64:
		size = 8
	default:
		return 0, u.fail()
	}
	b, err := u.need(size)
	if err != nil {
		return 0, err
	}
	switch size {
	case 1:
		return int64(int8(b[0])), nil
	case 2:
		return int64(int16(binary.BigEndian.Uint16(b))), nil
	case 4:
		return int64(int32(binary.BigEndian.Uint32(b))), nil
	}
	return int64(binary.BigEndian.Uint64(b)), nil
}

// str reads a string without boxing it.
func (u *unpacker) str() (string, error) {
	marker, err := u.byte()
	if err != nil {
		return "", err
	}
	n := int(marker & 0x0F)
	if marker&0xF0 != 0x80 {
		if n, err = u.length(marker, markerString8, markerStr16, markerStr32); err != nil {
			return "", err
		}
	}
	b, err := u.need(n)
	return string(b), err
}

// nameList reads a list of strings, such as a node's labels, straight into a
// []string, each interned.
func (u *unpacker) nameList() ([]string, error) {
	marker, err := u.byte()
	if err != nil {
		return nil, err
	}
	n := int(marker & 0x0F)
	if marker&0xF0 != 0x90 {
		if n, err = u.length(marker, markerList8, markerList16, markerList32); err != nil {
			return nil, err
		}
	}
	if n > len(u.buf)-u.pos {
		return nil, u.fail()
	}
	list := make([]string, n)
	for i := range list {
		if list[i], err = u.key(); err != nil {
			return nil, err
		}
	}
	return list, nil
}

// node reads a node's n fields, 3 or 4, into a Node without the []any of
// fields a structure is otherwise read into first.
func (u *unpacker) node(n, depth int) (Node, error) {
	var node Node
	var err error
	if node.ID, err = u.int(); err != nil {
		return Node{}, err
	}
	if node.Labels, err = u.nameList(); err != nil {
		return Node{}, err
	}
	props, err := u.value(depth + 1)
	if err != nil {
		return Node{}, err
	}
	var ok bool
	if node.Props, ok = props.(map[string]any); !ok {
		return Node{}, u.fail()
	}
	if n == 4 {
		if node.ElementID, err = u.str(); err != nil {
			return Node{}, err
		}
	}
	return node, nil
}

// fields reads a structure's n fields.
func (u *unpacker) fields(n, depth int) ([]any, error) {
	return u.list(n, depth)
}

func (u *unpacker) structure(n int, tag byte, depth int) (any, error) {
	if tag == tagNode && (n == 3 || n == 4) {
		node, err := u.node(n, depth)
		if err != nil {
			return nil, err
		}
		return node, nil
	}
	f, err := u.fields(n, depth)
	if err != nil {
		return nil, err
	}
	v, ok := decodeStructure(tag, f)
	if !ok {
		return nil, fmt.Errorf("%w: structure %q with %d fields", ErrMalformed, tag, n)
	}
	return v, nil
}

func asInt(v any) (int64, bool) {
	i, ok := v.(int64)
	return i, ok
}

func asFloat(v any) (float64, bool) {
	f, ok := v.(float64)
	return f, ok
}

func asString(v any) (string, bool) {
	s, ok := v.(string)
	return s, ok
}

func asProps(v any) (map[string]any, bool) {
	m, ok := v.(map[string]any)
	return m, ok
}

func asStrings(v any) ([]string, bool) {
	list, ok := v.([]any)
	if !ok {
		return nil, false
	}
	out := make([]string, len(list))
	for i, e := range list {
		if out[i], ok = e.(string); !ok {
			return nil, false
		}
	}
	return out, true
}

// decodeStructure makes a Go value of a structure's fields.
func decodeStructure(tag byte, f []any) (any, bool) {
	switch tag {
	case tagNode:
		return decodeNode(f)
	case tagRelationship:
		return decodeRelationship(f)
	case tagUnboundRel:
		return decodeUnbound(f)
	case tagPath:
		return decodePath(f)
	case tagDate:
		if len(f) != 1 {
			return nil, false
		}
		days, ok := asInt(f[0])
		if !ok {
			return nil, false
		}
		return dateFromDays(days), true
	case tagLocalTime:
		if len(f) != 1 {
			return nil, false
		}
		ns, ok := asInt(f[0])
		return LocalTime(ns), ok
	case tagTime:
		if len(f) != 2 {
			return nil, false
		}
		ns, ok1 := asInt(f[0])
		off, ok2 := asInt(f[1])
		return OffsetTime{Time: LocalTime(ns), Offset: time.Duration(off) * time.Second}, ok1 && ok2
	case tagLocalDateTime:
		if len(f) != 2 {
			return nil, false
		}
		sec, ok1 := asInt(f[0])
		ns, ok2 := asInt(f[1])
		return LocalDateTime{time.Unix(sec, ns).UTC()}, ok1 && ok2
	case tagDateTime, tagLegacyDateTime:
		if len(f) != 3 {
			return nil, false
		}
		sec, ok1 := asInt(f[0])
		ns, ok2 := asInt(f[1])
		off, ok3 := asInt(f[2])
		if !ok1 || !ok2 || !ok3 || off < -18*3600 || off > 18*3600 {
			return nil, false
		}
		zone := time.UTC
		if off != 0 {
			zone = time.FixedZone("", int(off))
		}
		if tag == tagLegacyDateTime {
			sec -= off
		}
		return time.Unix(sec, ns).In(zone), true
	case tagDateTimeZoneID, tagLegacyDateTimeZone:
		if len(f) != 3 {
			return nil, false
		}
		sec, ok1 := asInt(f[0])
		ns, ok2 := asInt(f[1])
		name, ok3 := asString(f[2])
		if !ok1 || !ok2 || !ok3 {
			return nil, false
		}
		loc, err := time.LoadLocation(name)
		if err != nil {
			return UnknownZoneDateTime{Seconds: sec, Nanos: ns, Zone: name, Local: tag == tagLegacyDateTimeZone}, true
		}
		if tag == tagLegacyDateTimeZone {
			// The seconds are the wall clock there.
			wall := time.Unix(sec, ns).UTC()
			return time.Date(wall.Year(), wall.Month(), wall.Day(), wall.Hour(), wall.Minute(), wall.Second(), wall.Nanosecond(), loc), true
		}
		return time.Unix(sec, ns).In(loc), true
	case tagDuration:
		if len(f) != 4 {
			return nil, false
		}
		months, ok1 := asInt(f[0])
		days, ok2 := asInt(f[1])
		secs, ok3 := asInt(f[2])
		ns, ok4 := asInt(f[3])
		return Duration{Months: months, Days: days, Seconds: secs, Nanos: int32(ns)}, ok1 && ok2 && ok3 && ok4 && ns >= math.MinInt32 && ns <= math.MaxInt32
	case tagPoint2D:
		if len(f) != 3 {
			return nil, false
		}
		srid, ok1 := asInt(f[0])
		x, ok2 := asFloat(f[1])
		y, ok3 := asFloat(f[2])
		return Point2D{SRID: uint32(srid), X: x, Y: y}, ok1 && ok2 && ok3
	case tagPoint3D:
		if len(f) != 4 {
			return nil, false
		}
		srid, ok1 := asInt(f[0])
		x, ok2 := asFloat(f[1])
		y, ok3 := asFloat(f[2])
		z, ok4 := asFloat(f[3])
		return Point3D{SRID: uint32(srid), X: x, Y: y, Z: z}, ok1 && ok2 && ok3 && ok4
	}
	return nil, false
}

func decodeNode(f []any) (Node, bool) {
	if len(f) != 3 && len(f) != 4 {
		return Node{}, false
	}
	id, ok1 := asInt(f[0])
	labels, ok2 := asStrings(f[1])
	props, ok3 := asProps(f[2])
	n := Node{ID: id, Labels: labels, Props: props}
	if len(f) == 4 {
		var ok bool
		if n.ElementID, ok = asString(f[3]); !ok {
			return Node{}, false
		}
	}
	return n, ok1 && ok2 && ok3
}

func decodeRelationship(f []any) (Relationship, bool) {
	if len(f) != 5 && len(f) != 8 {
		return Relationship{}, false
	}
	id, ok1 := asInt(f[0])
	start, ok2 := asInt(f[1])
	end, ok3 := asInt(f[2])
	typ, ok4 := asString(f[3])
	props, ok5 := asProps(f[4])
	r := Relationship{ID: id, StartID: start, EndID: end, Type: typ, Props: props}
	if len(f) == 8 {
		var a, b, c bool
		r.ElementID, a = asString(f[5])
		r.StartElementID, b = asString(f[6])
		r.EndElementID, c = asString(f[7])
		if !a || !b || !c {
			return Relationship{}, false
		}
	}
	return r, ok1 && ok2 && ok3 && ok4 && ok5
}

func decodeUnbound(f []any) (Relationship, bool) {
	if len(f) != 3 && len(f) != 4 {
		return Relationship{}, false
	}
	id, ok1 := asInt(f[0])
	typ, ok2 := asString(f[1])
	props, ok3 := asProps(f[2])
	r := Relationship{ID: id, Type: typ, Props: props}
	if len(f) == 4 {
		var ok bool
		if r.ElementID, ok = asString(f[3]); !ok {
			return Relationship{}, false
		}
	}
	return r, ok1 && ok2 && ok3
}

// decodePath turns Bolt's path, its distinct nodes and relationships with a
// list of indices walking them, into the nodes and relationships in order,
// each relationship given its start and end.
func decodePath(f []any) (Path, bool) {
	if len(f) != 3 {
		return Path{}, false
	}
	rawNodes, ok1 := f[0].([]any)
	rawRels, ok2 := f[1].([]any)
	rawIndices, ok3 := f[2].([]any)
	if !ok1 || !ok2 || !ok3 || len(rawNodes) == 0 || len(rawIndices)%2 != 0 {
		return Path{}, false
	}
	nodes := make([]Node, len(rawNodes))
	for i, n := range rawNodes {
		node, ok := n.(Node)
		if !ok {
			return Path{}, false
		}
		nodes[i] = node
	}
	rels := make([]Relationship, len(rawRels))
	for i, r := range rawRels {
		rel, ok := r.(Relationship)
		if !ok {
			return Path{}, false
		}
		rels[i] = rel
	}
	path := Path{Nodes: make([]Node, 0, len(rawIndices)/2+1), Relationships: make([]Relationship, 0, len(rawIndices)/2)}
	last := nodes[0]
	path.Nodes = append(path.Nodes, last)
	for i := 0; i < len(rawIndices); i += 2 {
		relIndex, ok1 := asInt(rawIndices[i])
		nodeIndex, ok2 := asInt(rawIndices[i+1])
		if !ok1 || !ok2 || relIndex == 0 || nodeIndex < 0 || nodeIndex >= int64(len(nodes)) {
			return Path{}, false
		}
		next := nodes[nodeIndex]
		var rel Relationship
		switch {
		case relIndex > 0 && relIndex <= int64(len(rels)):
			rel = rels[relIndex-1]
			rel.StartID, rel.StartElementID, rel.EndID, rel.EndElementID = last.ID, last.ElementID, next.ID, next.ElementID
		case relIndex < 0 && -relIndex <= int64(len(rels)):
			rel = rels[-relIndex-1]
			rel.StartID, rel.StartElementID, rel.EndID, rel.EndElementID = next.ID, next.ElementID, last.ID, last.ElementID
		default:
			return Path{}, false
		}
		path.Relationships = append(path.Relationships, rel)
		path.Nodes = append(path.Nodes, next)
		last = next
	}
	return path, true
}
