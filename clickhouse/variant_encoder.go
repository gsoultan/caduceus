// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/json"
	"fmt"
	"math/big"
	"net/netip"
	"slices"
	"strings"
	"time"
)

// wireTyper is an encoder that sends its column as a type other than the
// table's, which the server converts to the table's on the way in: a
// Dynamic column as a Variant of the types its values have, a JSON column
// as its text.
type wireTyper interface {
	wireType() string
}

// variantEncoder encodes a Variant column: the basic mode, the elements'
// prefixes, a discriminator for each value, then each element's values.
type variantEncoder struct {
	names []string
	elems []encoder
	disc  []byte
}

func newVariantEncoder(c *Conn, t *typeInfo) (*variantEncoder, error) {
	e := &variantEncoder{}
	for _, et := range t.elems {
		inner, err := newEncoder(c, et)
		if err != nil {
			return nil, err
		}
		e.names = append(e.names, et.text)
		e.elems = append(e.elems, inner)
	}
	return e, nil
}

func (e *variantEncoder) rows() int { return len(e.disc) }

func (e *variantEncoder) truncate(n int) {
	counts := make([]int, len(e.elems))
	for _, d := range e.disc[:n] {
		if d != nullDiscriminator {
			counts[d]++
		}
	}
	for i, el := range e.elems {
		el.truncate(counts[i])
	}
	e.disc = e.disc[:n]
}

func (e *variantEncoder) prefix(b []byte) []byte {
	b = appendUint64(b, 0) // the basic mode
	for _, el := range e.elems {
		b = el.prefix(b)
	}
	return b
}

func (e *variantEncoder) data(b []byte) []byte {
	b = append(b, e.disc...)
	for _, el := range e.elems {
		b = el.data(b)
	}
	return b
}

func (e *variantEncoder) appendZero() { e.disc = append(e.disc, nullDiscriminator) }

// append writes v into the element of its own type, if the Variant has it,
// or else the first that takes it; nil is NULL.
func (e *variantEncoder) append(v any) error {
	if isNil(v) {
		e.appendZero()
		return nil
	}
	v = deref(v)
	if natural, ok := naturalType(v); ok {
		if i := slices.Index(e.names, natural); i >= 0 && e.elems[i].append(v) == nil {
			e.disc = append(e.disc, byte(i))
			return nil
		}
	}
	for i, el := range e.elems {
		if el.append(v) == nil {
			e.disc = append(e.disc, byte(i))
			return nil
		}
	}
	return fmt.Errorf("%T is none of %s", v, strings.Join(e.names, ", "))
}

// naturalType is the ClickHouse type a Go value is written as when nothing
// else says which.
func naturalType(v any) (string, bool) {
	switch v.(type) {
	case string, []byte, json.RawMessage:
		return "String", true
	case bool:
		return "Bool", true
	case int8:
		return "Int8", true
	case int16:
		return "Int16", true
	case int32:
		return "Int32", true
	case int, int64:
		return "Int64", true
	case uint8:
		return "UInt8", true
	case uint16:
		return "UInt16", true
	case uint32:
		return "UInt32", true
	case uint, uint64:
		return "UInt64", true
	case float32:
		return "Float32", true
	case float64:
		return "Float64", true
	case time.Time:
		return "DateTime64(9)", true
	case time.Duration:
		return "IntervalNanosecond", true
	case *big.Int:
		return "Int256", true
	case netip.Addr:
		if v.(netip.Addr).Is4() {
			return "IPv4", true
		}
		return "IPv6", true
	case [16]byte:
		return "UUID", true
	case []string:
		return "Array(String)", true
	case []int64:
		return "Array(Int64)", true
	case []float64:
		return "Array(Float64)", true
	case map[string]string:
		return "Map(String, String)", true
	}
	return "", false
}

// dynamicEncoder encodes a Dynamic column as a Variant of the types its
// values have, each value's naturalType, which the server converts to
// Dynamic keeping each value's type.
type dynamicEncoder struct {
	c       *Conn
	variant *variantEncoder
	// values are the rows as given, until the block is written, since the
	// types they need are known only once all are in.
	values []any
}

func (e *dynamicEncoder) rows() int { return len(e.values) }

func (e *dynamicEncoder) truncate(n int) {
	clear(e.values[n:])
	e.values = e.values[:n]
	e.variant = nil
}

func (e *dynamicEncoder) appendZero() { e.values = append(e.values, nil) }

func (e *dynamicEncoder) append(v any) error {
	if isNil(v) {
		e.appendZero()
		return nil
	}
	v = deref(v)
	if _, ok := naturalType(v); !ok {
		return fmt.Errorf("a %T cannot go into a Dynamic column: it has no ClickHouse type of its own", v)
	}
	e.values = append(e.values, v)
	e.variant = nil
	return nil
}

// build encodes the values as a Variant of their types.
func (e *dynamicEncoder) build() *variantEncoder {
	if e.variant != nil {
		return e.variant
	}
	var names []string
	for _, v := range e.values {
		if v == nil {
			continue
		}
		name, _ := naturalType(v)
		if !slices.Contains(names, name) {
			names = append(names, name)
		}
	}
	slices.Sort(names)
	if len(names) == 0 {
		names = []string{"String"} // a Variant of nothing is not a type
	}
	t, err := parseType("Variant(" + strings.Join(names, ", ") + ")")
	if err == nil {
		e.variant, err = newVariantEncoder(e.c, t)
	}
	if err != nil {
		panic(err) // the names are the driver's own
	}
	for _, v := range e.values {
		if err := e.variant.append(v); err != nil {
			panic(err) // each value has its own type among them
		}
	}
	return e.variant
}

func (e *dynamicEncoder) wireType() string {
	v := e.build()
	return "Variant(" + strings.Join(v.names, ", ") + ")"
}

func (e *dynamicEncoder) prefix(b []byte) []byte { return e.build().prefix(b) }
func (e *dynamicEncoder) data(b []byte) []byte   { return e.build().data(b) }

// jsonEncoder encodes a JSON column as its text, a String column, which
// the server parses: a string, []byte or json.RawMessage as it is, and
// anything else, a map or a struct, as encoding/json writes it.
type jsonEncoder struct {
	stringEncoder
}

func (e *jsonEncoder) wireType() string { return "String" }

func (e *jsonEncoder) appendZero() { _ = e.stringEncoder.append("{}") }

func (e *jsonEncoder) append(v any) error {
	switch x := deref(v).(type) {
	case string, []byte:
		return e.stringEncoder.append(x)
	case json.RawMessage:
		return e.stringEncoder.append([]byte(x))
	}
	text, err := json.Marshal(v)
	if err != nil {
		return err
	}
	return e.stringEncoder.append(text)
}
