// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"encoding/binary"
	"fmt"
)

// statement is a statement prepared on the server.
type statement struct {
	id      uint32
	sql     string
	params  int
	columns []Column
	// raw are the column definitions as the server sent them, so that the
	// copies it sends with every execution can be recognised rather than
	// parsed again.
	raw [][]byte

	// prev and next link the statement into its cache's recency list.
	prev, next *statement
}

// prepare sends COM_STMT_PREPARE and reads the statement it creates.
func (c *Conn) prepare(sql string) (*statement, error) {
	buf := append(c.command(comStmtPrepare), sql...)
	if err := c.send(buf); err != nil {
		return nil, err
	}
	p, err := c.readPacket()
	if err != nil {
		return nil, err
	}
	switch {
	case firstByte(p) == headerErr:
		return nil, parseError(p)
	case firstByte(p) != headerOK || len(p) < 12:
		return nil, c.fail(ErrMalformed)
	}
	s := &statement{
		id:     binary.LittleEndian.Uint32(p[1:]),
		sql:    sql,
		params: int(binary.LittleEndian.Uint16(p[7:])),
	}
	columns := int(binary.LittleEndian.Uint16(p[5:]))
	if err := c.skipDefinitions(s.params); err != nil {
		return nil, err
	}
	if s.columns, s.raw, err = c.readColumns(columns, nil, nil); err != nil {
		return nil, err
	}
	return s, nil
}

// skipDefinitions reads n definitions, of parameters, and the EOF after them.
func (c *Conn) skipDefinitions(n int) error {
	for range n {
		if _, err := c.readPacket(); err != nil {
			return err
		}
	}
	return c.skipEOF(n)
}

// skipEOF reads the EOF that, without CLIENT_DEPRECATE_EOF, follows a
// non-empty list of definitions.
func (c *Conn) skipEOF(n int) error {
	if n == 0 || c.caps&clientDeprecateEOF != 0 {
		return nil
	}
	p, err := c.readPacket()
	if err != nil {
		return err
	}
	if !isEOF(p) {
		return c.fail(ErrMalformed)
	}
	return nil
}

// readColumns reads n column definitions. A definition the same as the one in
// raw at its position is not parsed again: known's is used.
func (c *Conn) readColumns(n int, known []Column, raw [][]byte) ([]Column, [][]byte, error) {
	if n == 0 {
		return nil, nil, nil
	}
	same := len(known) == n && len(raw) == n
	var columns []Column
	if same {
		columns = known
	}
	for i := range n {
		p, err := c.readPacket()
		if err != nil {
			return nil, nil, err
		}
		if same && string(raw[i]) == string(p) {
			continue
		}
		if same {
			// The result's shape changed, as after an ALTER TABLE: start a
			// fresh description rather than change the one rows may hold.
			columns, raw = append([]Column(nil), known...), append([][]byte(nil), raw...)
			same = false
		}
		if columns == nil {
			columns, raw = make([]Column, n), make([][]byte, n)
		}
		col, ok := parseColumn(p)
		if !ok {
			return nil, nil, c.fail(ErrMalformed)
		}
		columns[i], raw[i] = col, append([]byte(nil), p...)
	}
	return columns, raw, c.skipEOF(n)
}

// execute sends COM_STMT_EXECUTE with the arguments bound.
func (c *Conn) execute(s *statement, args []any) error {
	if len(args) != s.params {
		return fmt.Errorf("mysql: the statement takes %d arguments, and %d were given", s.params, len(args))
	}
	b := &c.binder
	b.reset(len(args), c.location)
	for i, arg := range args {
		if err := b.bind(i, arg); err != nil {
			return err
		}
	}
	buf := c.command(comStmtExecute)
	buf = binary.LittleEndian.AppendUint32(buf, s.id)
	buf = append(buf, 0, 1, 0, 0, 0) // no cursor, one iteration
	if len(args) > 0 {
		buf = append(buf, b.nulls...)
		buf = append(buf, 1)
		buf = append(buf, b.types...)
		buf = append(buf, b.values...)
	}
	if len(buf)-4 > c.maxPacket {
		return fmt.Errorf("mysql: the arguments make a packet of %d bytes, over the limit of %d", len(buf)-4, c.maxPacket)
	}
	return c.send(buf)
}
