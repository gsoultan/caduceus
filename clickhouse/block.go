// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"bytes"
	"fmt"
)

// block is a block of a result: its columns, and the bytes they lie in.
type block struct {
	columns  []Column
	decoders []column
	// types are the raw type of each column, to know a later block's
	// columns for the same without parsing them again.
	types [][]byte
	rows  int
	data  []byte
}

// readBlock reads a block, reusing the decoders of the columns it shares
// with the block read into b before.
func (c *Conn) readBlock(b *block) error {
	if err := c.blockInfo(); err != nil {
		return err
	}
	columns, err := c.count(1 << 16)
	if err != nil {
		return err
	}
	rows, err := c.count(c.maxBlock)
	if err != nil {
		return err
	}
	if columns == 0 {
		// The empty block that ends a result: it says nothing of the
		// columns, which stay as the header named them.
		if rows != 0 {
			return c.fail(fmt.Errorf("clickhouse: a block of %d rows and no columns: %w", rows, ErrMalformed))
		}
		b.rows = 0
		return nil
	}
	if len(b.columns) != columns {
		b.columns = make([]Column, columns)
		b.decoders = make([]column, columns)
		b.types = make([][]byte, columns)
	}
	b.rows = rows
	c.pin = c.r
	defer func() { c.pin = -1 }()
	for i := range columns {
		if err := c.readColumn(b, i, rows); err != nil {
			return err
		}
	}
	b.data = c.buf[c.pin:c.r]
	return nil
}

func (c *Conn) readColumn(b *block, i, rows int) error {
	name, err := c.bytes()
	if err != nil {
		return err
	}
	if b.columns[i].Name != string(name) {
		b.columns[i].Name = string(name)
	}
	typ, err := c.bytes()
	if err != nil {
		return err
	}
	if b.decoders[i] == nil || !bytes.Equal(b.types[i], typ) {
		if err := c.newDecoder(b, i, typ); err != nil {
			return err
		}
	}
	if c.revision >= revCustomSerialization {
		custom, err := c.byte()
		if err != nil {
			return err
		}
		if custom != 0 {
			return c.fail(fmt.Errorf("clickhouse: column %s has a custom serialization: %w", name, ErrMalformed))
		}
	}
	if rows == 0 {
		return nil
	}
	d := b.decoders[i]
	if err := d.prefix(c); err != nil {
		return err
	}
	return d.read(c, rows)
}

func (c *Conn) newDecoder(b *block, i int, typ []byte) error {
	t, err := parseType(string(typ))
	if err != nil {
		return c.fail(err)
	}
	d, err := newColumn(c, t)
	if err != nil {
		// The column's data cannot be skipped without knowing its type.
		return c.fail(err)
	}
	b.types[i] = append(b.types[i][:0], typ...)
	b.decoders[i] = d
	b.columns[i] = Column{Name: b.columns[i].Name, Type: t.text, decoder: d}
	return nil
}

// blockInfo reads a block's header fields, which the driver has no use for.
func (c *Conn) blockInfo() error {
	for range 8 {
		field, err := c.uvarint()
		if err != nil {
			return err
		}
		switch field {
		case 0:
			return nil
		case 1: // is_overflows
			err = c.skip(1)
		case 2: // bucket_num
			err = c.skip(4)
		default:
			return c.fail(fmt.Errorf("clickhouse: block info field %d: %w", field, ErrMalformed))
		}
		if err != nil {
			return err
		}
	}
	return c.fail(ErrMalformed)
}
