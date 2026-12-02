// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"fmt"
)

// lowCardinalityEncoder encodes a LowCardinality column: the distinct
// values, then each value's index among them. Of a LowCardinality of a
// Nullable, index 0 is NULL.
type lowCardinalityEncoder struct {
	dict     encoder
	nullable bool
	// seen maps each distinct value, as its wire bytes, to its index.
	seen    map[string]uint32
	indexes []uint32
}

func newLowCardinalityEncoder(c *Conn, t *typeInfo) (encoder, error) {
	if len(t.elems) != 1 {
		return nil, fmt.Errorf("clickhouse: type %q is malformed", t.text)
	}
	elem, nullable := t.elems[0], false
	if elem.base == "Nullable" && len(elem.elems) == 1 {
		elem, nullable = elem.elems[0], true
	}
	dict, err := newEncoder(c, elem)
	if err != nil {
		return nil, err
	}
	switch dict.(type) {
	case *stringEncoder, *fixedEncoder:
	default:
		return nil, fmt.Errorf("clickhouse: type %q is not supported", t.text)
	}
	e := &lowCardinalityEncoder{dict: dict, nullable: nullable, seen: map[string]uint32{}}
	e.truncate(0)
	return e, nil
}

func (e *lowCardinalityEncoder) rows() int { return len(e.indexes) }

// truncate drops values, but not the dictionary, which the values kept may
// use and the others do no harm in.
func (e *lowCardinalityEncoder) truncate(n int) {
	e.indexes = e.indexes[:n]
	if n == 0 {
		clear(e.seen)
		e.dict.truncate(0)
		if e.nullable {
			// Index 0 is NULL.
			e.dict.appendZero()
		}
	}
}

func (e *lowCardinalityEncoder) appendZero() {
	if e.nullable {
		e.indexes = append(e.indexes, 0)
		return
	}
	e.dict.appendZero()
	e.add()
}

func (e *lowCardinalityEncoder) append(v any) error {
	if e.nullable && isNil(v) {
		e.indexes = append(e.indexes, 0)
		return nil
	}
	if err := e.dict.append(deref(v)); err != nil {
		return err
	}
	e.add()
	return nil
}

// add indexes the value just appended to the dictionary, or, if the
// dictionary had it already, takes it off again and indexes the first.
func (e *lowCardinalityEncoder) add() {
	n := e.dict.rows() - 1
	var key []byte
	switch d := e.dict.(type) {
	case *stringEncoder:
		key = d.last()
	case *fixedEncoder:
		key = d.buf[n*d.width:]
	}
	if i, ok := e.seen[string(key)]; ok {
		e.dict.truncate(n)
		e.indexes = append(e.indexes, i)
		return
	}
	e.seen[string(key)] = uint32(n)
	e.indexes = append(e.indexes, uint32(n))
}

func (e *lowCardinalityEncoder) prefix(b []byte) []byte { return appendUint64(b, lcSharedDictionaries) }

const lcNeedUpdateDictionary = 1 << 10

func (e *lowCardinalityEncoder) data(b []byte) []byte {
	keys := e.dict.rows()
	var width uint64
	switch {
	case keys <= 1<<8:
		width = 0
	case keys <= 1<<16:
		width = 1
	default:
		width = 2
	}
	b = appendUint64(b, width|lcHasAdditionalKeys|lcNeedUpdateDictionary)
	b = appendUint64(b, uint64(keys))
	b = e.dict.data(b)
	b = appendUint64(b, uint64(len(e.indexes)))
	for _, i := range e.indexes {
		switch width {
		case 0:
			b = append(b, byte(i))
		case 1:
			b = binary.LittleEndian.AppendUint16(b, uint16(i))
		default:
			b = binary.LittleEndian.AppendUint32(b, i)
		}
	}
	return b
}
