// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import "math/bits"

// parseRows reads a rows event's body after the common header.
func (d *Decoder) parseRows(h Header, op Op, body []byte, idLen int, v2 bool) (*RowsEvent, error) {
	r := reader{b: body}
	id := r.uint(idLen)
	flags := r.u16()
	if v2 {
		extra := int(r.u16())
		if extra < 2 {
			return nil, ErrMalformed
		}
		r.take(extra - 2)
	}
	columns := r.lenenc()
	if r.bad || columns > maxTableMapColumnsCheck {
		return nil, ErrMalformed
	}
	t, ok := d.tables[id]
	if !ok {
		return nil, ErrUnknownTable
	}
	n := int(columns)
	if n != len(t.Columns) {
		return nil, ErrMalformed
	}
	presentBefore := r.take((n + 7) / 8)
	presentAfter := presentBefore
	if op == Update {
		presentAfter = r.take((n + 7) / 8)
	}
	if r.bad {
		return nil, ErrMalformed
	}
	e := &RowsEvent{Header: h, Op: op, Table: t, Flags: flags}
	b := r.rest()
	for len(b) > 0 {
		before := len(b)
		var row Row
		var err error
		switch op {
		case Insert:
			row.After, b, err = readImage(t, presentAfter, b)
		case Delete:
			row.Before, b, err = readImage(t, presentBefore, b)
		case Update:
			if row.Before, b, err = readImage(t, presentBefore, b); err == nil {
				row.After, b, err = readImage(t, presentAfter, b)
			}
		}
		if err != nil {
			return nil, err
		}
		if len(b) == before {
			// An image of no columns takes no bytes: what remains
			// would be read as rows forever.
			return nil, ErrMalformed
		}
		e.Rows = append(e.Rows, row)
	}
	return e, nil
}

// readImage reads one row image: a NULL bitmap over the columns present, then
// the value of each present column that is not NULL.
func readImage(t *Table, present []byte, b []byte) ([]any, []byte, error) {
	count := 0
	for _, c := range present {
		count += bits.OnesCount8(c)
	}
	nulls := (count + 7) / 8
	if len(b) < nulls {
		return nil, nil, ErrMalformed
	}
	nullBits, b := b[:nulls], b[nulls:]
	values := make([]any, len(t.Columns))
	j := 0
	for i := range t.Columns {
		if present[i/8]&(1<<(i%8)) == 0 {
			values[i] = Missing
			continue
		}
		isNull := nullBits[j/8]&(1<<(j%8)) != 0
		j++
		if isNull {
			continue
		}
		v, n, err := decodeValue(&t.Columns[i], b)
		if err != nil {
			return nil, nil, err
		}
		if n < 0 {
			return nil, nil, ErrMalformed
		}
		values[i], b = v, b[n:]
	}
	return values, b, nil
}
