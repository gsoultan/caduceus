// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"context"
	"errors"
	"slices"
	"strings"

	"github.com/gsoultan/caduceus/wire"
)

// copyFrom streams rows into a table with COPY.
//
// It takes two round trips whatever the number of rows. The first learns the
// column types, from a Parse and Describe of a SELECT over the columns. The
// second carries the COPY command, the rows, and what ends them; the rows are
// encoded for the described types as they are pulled from the source.
//
// Outside a transaction it runs in one of its own, begun before the describe
// and committed behind the rows. That does two things. The lock Parse takes on
// the table is held until the COPY has run, so the types described are the
// types written to: a column cannot be altered in between, which matters once
// values are sent in binary, where four bytes meant as an int4 would be read
// as whatever the column had become. And a COPY that changes format part way,
// which is two COPY statements, is still all or nothing. Inside a transaction
// the caller's does both.
//
// COPY itself is sent as a simple Query, as libpq and every other driver send
// it. The extended protocol would save the transaction, but poolers have had
// defects following a COPY through it.
func (s *Conn) copyFrom(ctx context.Context, request copyRequest) (int64, error) {
	if request.Rows == nil {
		return 0, ErrNoCopySource
	}
	if err := s.begin(ctx); err != nil {
		return 0, err
	}
	defer s.abandonOnPanic()
	copied, err := s.copyRows(request)
	return copied, s.finish(err)
}

func (s *Conn) copyRows(request copyRequest) (int64, error) {
	query, target := s.copyText(request.Table, request.Columns)

	// A transaction begun and not yet sent is the caller's as much as one the
	// server already knows of: its BEGIN goes with the describe.
	own := s.txStatus() == wire.TxIdle
	oids, err := s.describeColumns(query, own)
	if err != nil {
		return 0, err
	}
	stream := copyStream{session: s, target: target, oids: oids, own: own}
	stream.open()
	if err := sendRows(&stream, request.Rows); err != nil {
		return 0, stream.abandon(err)
	}
	if err := stream.finish(); err != nil {
		_, _ = stream.result()
		return 0, err
	}
	return stream.result()
}

// copyText returns the SELECT that describes a copy's columns and the target
// its COPY names, rendered once for a table and columns and reused while the
// copies that follow name the same ones, as a loader's do.
func (s *Conn) copyText(table, columns []string) (query, target string) {
	if s.copySelect != "" && slices.Equal(s.copyTable, table) && slices.Equal(s.copyColumns, columns) {
		return s.copySelect, s.copyTarget
	}
	name := Identifier(table).Sanitize()
	quoted := make([]string, len(columns))
	for i, column := range columns {
		quoted[i] = QuoteIdentifier(column)
	}
	list := strings.Join(quoted, ", ")
	s.copyTable, s.copyColumns = slices.Clone(table), slices.Clone(columns)
	s.copySelect, s.copyTarget = "SELECT "+list+" FROM "+name, name+" ("+list+")"
	return s.copySelect, s.copyTarget
}

// describeColumns returns the types of a query's columns, first beginning a
// transaction if own is set. If the describe fails, that transaction is rolled
// back before the failure is returned. Without own, the BEGIN of a caller's
// transaction that is still waiting goes in front, inside the describe's Sync,
// so the server refusing it fails the describe and nothing is copied.
func (s *Conn) describeColumns(sql string, own bool) ([]uint32, error) {
	buf := s.conn.Buffer()
	if own {
		buf = wire.AppendQuery(buf, "BEGIN")
	}
	buf = s.appendBegin(s.closeEvicted(buf))
	buf = wire.AppendParse(buf, "", sql, nil)
	buf = wire.AppendDescribe(buf, 'S', "")
	s.began()
	if err := s.conn.Send(wire.AppendSync(buf)); err != nil {
		return nil, err
	}
	var began error
	if own {
		if _, began = s.drain(nil); began != nil && !isServerError(began) {
			return nil, began
		}
	}
	oids, err := s.readColumnTypes()
	if err == nil && began == nil {
		return oids, nil
	}
	if err != nil && !isServerError(err) {
		return nil, err
	}
	if own {
		if rollback := s.rollbackOwn(); rollback != nil {
			return nil, rollback
		}
	}
	return nil, errors.Join(began, err)
}

// readColumnTypes reads the replies to a Parse and Describe up to their
// ReadyForQuery, as readDescription does, keeping only the column types. They
// go into the connection's copyTypes, which the copy in progress uses and the
// next one overwrites.
func (s *Conn) readColumnTypes() ([]uint32, error) {
	var failure error
	oids := s.copyTypes[:0]
	for {
		kind, body, err := s.receive()
		if err != nil {
			return nil, err
		}
		switch kind {
		case wire.MsgRowDescription:
			oids, err = wire.AppendRowTypes(oids[:0], body)
			s.copyTypes = oids
		case wire.MsgErrorResponse:
			if failure == nil {
				failure = wire.ParseError(body)
			}
		case wire.MsgReadyForQuery:
			if failure != nil {
				return nil, failure
			}
			return oids, nil
		}
		if err != nil {
			return nil, err
		}
	}
}

// rollbackOwn ends the transaction a COPY began for itself. It returns only a
// failure of the connection; a server's complaint about the ROLLBACK changes
// nothing about what the caller is told.
func (s *Conn) rollbackOwn() error {
	if err := s.conn.Send(wire.AppendQuery(s.conn.Buffer(), "ROLLBACK")); err != nil {
		return err
	}
	if _, err := s.drain(nil); err != nil && !isServerError(err) {
		return err
	}
	return nil
}

// sendRows writes every row of the source to the stream.
func sendRows(stream *copyStream, rows CopySource) error {
	// Once the server has refused the COPY the rest would be discarded, so
	// the stream ends, and the refusal is what result reports.
	for !stream.refused() && rows.Next() {
		values, err := rows.Values()
		if err != nil {
			return err
		}
		if err := stream.write(values); err != nil {
			return err
		}
	}
	return rows.Err()
}

func isServerError(err error) bool {
	var failure *wire.Error
	return errors.As(err, &failure)
}
