// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"bytes"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/gsoultan/caduceus/internal/numtext"
	"math"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/internal/jsontok"
)

// Type is a parsed Trino type, such as decimal(10,2), array(varchar) or
// row(id bigint, tags map(varchar, integer)).
type Type struct {
	// Raw is the type as the coordinator wrote it.
	Raw string
	// Name is the type's name without its parameters, in lower case, such
	// as decimal, timestamp with time zone or array.
	Name string
	// Params are the numeric or named parameters, such as the precision
	// and scale of a decimal, or the length of a varchar.
	Params []string
	// Elem is an array's element type.
	Elem *Type
	// Key and Value are a map's types.
	Key, Value *Type
	// Fields are a row's fields.
	Fields []Field
}

// Field is a field of a row type. Its name is empty when the row has none.
type Field struct {
	Name string
	Type *Type
}

// maxTypeDepth bounds how deeply types nest, so a hostile type cannot run
// the parser out of stack.
const maxTypeDepth = 32

// ErrBadType is a type string that does not parse.
var ErrBadType = errors.New("trino: bad type")

// ParseType parses a Trino type as the coordinator writes it in a result's
// columns.
func ParseType(s string) (*Type, error) {
	p := &typeParser{s: s}
	t, err := p.typ(0)
	if err != nil {
		return nil, err
	}
	p.space()
	if p.i != len(p.s) {
		return nil, fmt.Errorf("%w: unexpected %q", ErrBadType, p.s[p.i:])
	}
	return t, nil
}

type typeParser struct {
	s string
	i int
}

func (p *typeParser) space() {
	for p.i < len(p.s) && p.s[p.i] == ' ' {
		p.i++
	}
}

func isWordByte(b byte) bool {
	return b == '_' || b >= '0' && b <= '9' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z'
}

func (p *typeParser) word() string {
	p.space()
	start := p.i
	for p.i < len(p.s) && isWordByte(p.s[p.i]) {
		p.i++
	}
	return p.s[start:p.i]
}

// words reads the words of a name, such as double or interval day to
// second.
func (p *typeParser) words() string {
	var parts []string
	for {
		save := p.i
		w := p.word()
		if w == "" {
			p.i = save
			break
		}
		parts = append(parts, strings.ToLower(w))
	}
	return strings.Join(parts, " ")
}

func (p *typeParser) expect(b byte) error {
	p.space()
	if p.i >= len(p.s) || p.s[p.i] != b {
		return fmt.Errorf("%w: expected %q", ErrBadType, b)
	}
	p.i++
	return nil
}

func (p *typeParser) peek() byte {
	p.space()
	if p.i >= len(p.s) {
		return 0
	}
	return p.s[p.i]
}

func (p *typeParser) typ(depth int) (*Type, error) {
	if depth > maxTypeDepth {
		return nil, fmt.Errorf("%w: nested too deeply", ErrBadType)
	}
	p.space()
	start := p.i
	t := &Type{Name: p.words()}
	if t.Name == "" {
		return nil, fmt.Errorf("%w: expected a type name", ErrBadType)
	}
	if p.peek() == '(' {
		p.i++
		var err error
		switch t.Name {
		case "array":
			t.Elem, err = p.typ(depth + 1)
		case "map":
			if t.Key, err = p.typ(depth + 1); err == nil {
				if err = p.expect(','); err == nil {
					t.Value, err = p.typ(depth + 1)
				}
			}
		case "row":
			err = p.fields(t, depth)
		default:
			err = p.params(t)
		}
		if err != nil {
			return nil, err
		}
		if err := p.expect(')'); err != nil {
			return nil, err
		}
		// timestamp(3) with time zone
		if rest := p.words(); rest != "" {
			t.Name += " " + rest
		}
	}
	t.Raw = strings.TrimSpace(p.s[start:p.i])
	return t, nil
}

func (p *typeParser) params(t *Type) error {
	for {
		w := p.word()
		if w == "" {
			return fmt.Errorf("%w: expected a parameter", ErrBadType)
		}
		t.Params = append(t.Params, w)
		if p.peek() != ',' {
			return nil
		}
		p.i++
	}
}

// multiword are the names whose first word could be read as a field's
// name.
var multiword = map[string]bool{"timestamp": true, "time": true, "interval": true, "double": true}

func (p *typeParser) fields(t *Type, depth int) error {
	for {
		var f Field
		if p.peek() == '"' {
			p.i++
			var b strings.Builder
			for {
				if p.i >= len(p.s) {
					return fmt.Errorf("%w: unterminated field name", ErrBadType)
				}
				c := p.s[p.i]
				p.i++
				if c == '"' {
					if p.i < len(p.s) && p.s[p.i] == '"' {
						p.i++
						b.WriteByte('"')
						continue
					}
					break
				}
				b.WriteByte(c)
			}
			f.Name = b.String()
		} else {
			save := p.i
			w := p.word()
			p.space()
			if w != "" && !multiword[strings.ToLower(w)] && p.i < len(p.s) && isWordByte(p.s[p.i]) {
				f.Name = w
			} else {
				p.i = save
			}
		}
		var err error
		if f.Type, err = p.typ(depth + 1); err != nil {
			return err
		}
		t.Fields = append(t.Fields, f)
		if p.peek() != ',' {
			return nil
		}
		p.i++
	}
}

// String is the type as the coordinator wrote it.
func (t *Type) String() string { return t.Raw }

// Convert turns a value as the protocol's JSON carries it into its Go
// form:
//
//   - boolean is a bool; tinyint, smallint, integer and bigint are int64;
//     real and double are float64, NaN and the infinities included.
//   - decimal is a string, which keeps every digit; Assign parses it into
//     a float or an integer.
//   - varbinary is a []byte.
//   - date is a time.Time at midnight UTC; timestamp is a time.Time in UTC
//     holding the wall clock it names; timestamp with time zone is a
//     time.Time in its zone. Digits past nanoseconds are dropped.
//   - array and row are []any; map is a map[string]any, its keys as the
//     protocol writes them.
//   - The rest, such as varchar, char, json, uuid, time and the intervals,
//     are strings.
//
// NULL is nil.
func (t *Type) Convert(v any) (any, error) { return t.convert(v) }

func (t *Type) convert(v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch t.Name {
	case "boolean":
		if b, ok := v.(bool); ok {
			return b, nil
		}
	case "tinyint", "smallint", "integer", "bigint":
		if n, ok := v.(json.Number); ok {
			return strconv.ParseInt(string(n), 10, 64)
		}
	case "real", "double":
		switch v := v.(type) {
		case json.Number:
			return strconv.ParseFloat(string(v), 64)
		case string:
			switch v {
			case "NaN":
				return math.NaN(), nil
			case "Infinity":
				return math.Inf(1), nil
			case "-Infinity":
				return math.Inf(-1), nil
			}
		}
	case "decimal":
		switch v := v.(type) {
		case string:
			return v, nil
		case json.Number:
			return string(v), nil
		}
	case "varbinary":
		if s, ok := v.(string); ok {
			return base64.StdEncoding.DecodeString(s)
		}
	case "date":
		if s, ok := v.(string); ok {
			return time.Parse("2006-01-02", s)
		}
	case "timestamp":
		if s, ok := v.(string); ok {
			return parseTimestamp(s, time.UTC)
		}
	case "timestamp with time zone":
		if s, ok := v.(string); ok {
			at, zone, ok := strings.Cut(s, " ")
			if !ok {
				break
			}
			rest, zone, ok := strings.Cut(zone, " ")
			if !ok {
				break
			}
			loc, err := location(zone)
			if err != nil {
				return nil, err
			}
			return parseTimestamp(at+" "+rest, loc)
		}
	case "array":
		if items, ok := v.([]any); ok && t.Elem != nil {
			out := make([]any, len(items))
			for i, item := range items {
				var err error
				if out[i], err = t.Elem.convert(item); err != nil {
					return nil, err
				}
			}
			return out, nil
		}
	case "map":
		if m, ok := v.(map[string]any); ok && t.Value != nil {
			out := make(map[string]any, len(m))
			for k, item := range m {
				value, err := t.Value.convert(item)
				if err != nil {
					return nil, err
				}
				out[k] = value
			}
			return out, nil
		}
	case "row":
		switch items := v.(type) {
		case []any:
			if len(items) != len(t.Fields) {
				return nil, fmt.Errorf("a row of %d fields has %d values", len(t.Fields), len(items))
			}
			out := make([]any, len(items))
			for i, item := range items {
				var err error
				if out[i], err = t.Fields[i].Type.convert(item); err != nil {
					return nil, err
				}
			}
			return out, nil
		case map[string]any:
			out := make([]any, len(t.Fields))
			for i, f := range t.Fields {
				var err error
				if out[i], err = f.Type.convert(items[f.Name]); err != nil {
					return nil, err
				}
			}
			return out, nil
		}
	default:
		switch v := v.(type) {
		case string:
			return v, nil
		case json.Number:
			return string(v), nil
		default:
			// A type this client does not know, such as a structure a
			// plugin adds, is passed on as JSON decoded it.
			return v, nil
		}
	}
	return nil, fmt.Errorf("unexpected %T for %s", v, t.Raw)
}

// convertJSON converts one value as the coordinator wrote it, in JSON.
// Scalars are converted straight from their text; arrays, maps and rows go
// through encoding/json and convert.
func (t *Type) convertJSON(tok []byte) (any, error) {
	switch tok[0] {
	case 'n':
		if string(tok) == "null" {
			return nil, nil
		}
	case 't':
		if string(tok) == "true" {
			return t.convert(true)
		}
	case 'f':
		if string(tok) == "false" {
			return t.convert(false)
		}
	case '"':
		s, err := jsontok.Unquote(tok)
		if err != nil {
			return nil, err
		}
		return t.convert(s)
	case '[', '{':
		dec := json.NewDecoder(bytes.NewReader(tok))
		dec.UseNumber()
		var v any
		if err := dec.Decode(&v); err != nil {
			return nil, err
		}
		return t.convert(v)
	default:
		if !jsontok.ValidNumber(tok) {
			break
		}
		switch t.Name {
		case "tinyint", "smallint", "integer", "bigint":
			return numtext.ParseInt(tok, 64)
		case "real", "double":
			return numtext.ParseFloat(tok, 64)
		}
		return t.convert(json.Number(tok))
	}
	return nil, jsontok.ErrSyntax
}

// parseTimestamp parses 2001-08-22 03:04:05.321, with up to twelve
// fractional digits, of which it keeps nine.
func parseTimestamp(s string, loc *time.Location) (time.Time, error) {
	if dot := strings.IndexByte(s, '.'); dot >= 0 && len(s)-dot-1 > 9 {
		s = s[:dot+10]
	}
	return time.ParseInLocation("2006-01-02 15:04:05.999999999", s, loc)
}

var zones sync.Map

// location resolves a zone as Trino writes it: an IANA name, UTC, or an
// offset such as +08:00. Names are cached; the time zone database is
// loaded once per name.
func location(zone string) (*time.Location, error) {
	if loc, ok := zones.Load(zone); ok {
		return loc.(*time.Location), nil
	}
	var loc *time.Location
	if len(zone) == 6 && (zone[0] == '+' || zone[0] == '-') && zone[3] == ':' {
		h, err1 := strconv.Atoi(zone[1:3])
		m, err2 := strconv.Atoi(zone[4:6])
		if err1 != nil || err2 != nil || h > 23 || m > 59 {
			return nil, fmt.Errorf("bad zone offset %q", zone)
		}
		offset := (h*60 + m) * 60
		if zone[0] == '-' {
			offset = -offset
		}
		loc = time.FixedZone(zone, offset)
	} else {
		var err error
		if loc, err = time.LoadLocation(zone); err != nil {
			return nil, fmt.Errorf("unknown zone %q", zone)
		}
	}
	zones.Store(zone, loc)
	return loc, nil
}
