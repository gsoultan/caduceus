// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/thrift"
)

// TTypeId
const (
	typeBoolean = iota
	typeTinyInt
	typeSmallInt
	typeInt
	typeBigInt
	typeFloat
	typeDouble
	typeString
	typeTimestamp
	typeBinary
	typeArray
	typeMap
	typeStruct
	typeUnion
	typeUserDefined
	typeDecimal
	typeNull
	typeDate
	typeVarchar
	typeChar
	typeIntervalYearMonth
	typeIntervalDayTime
	typeTimestampLocalTZ
)

var typeNames = [...]string{
	"BOOLEAN", "TINYINT", "SMALLINT", "INT", "BIGINT", "FLOAT", "DOUBLE",
	"STRING", "TIMESTAMP", "BINARY", "ARRAY", "MAP", "STRUCT", "UNIONTYPE",
	"USER_DEFINED", "DECIMAL", "VOID", "DATE", "VARCHAR", "CHAR",
	"INTERVAL_YEAR_MONTH", "INTERVAL_DAY_TIME", "TIMESTAMP WITH LOCAL TIME ZONE",
}

// Column describes a result column.
type Column struct {
	// Name is the column's name. Hive names columns table.column unless
	// hive.resultset.use.unique.column.names is false.
	Name string
	// Type is the column's type, with its qualifiers, such as INT,
	// DECIMAL(10,2) or VARCHAR(20).
	Type    string
	Comment string
	typeID  int64
}

func readColumns(schema thrift.Fields) ([]Column, error) {
	if schema == nil {
		return nil, nil
	}
	descs, _ := schema[1].([]thrift.Fields)
	cols := make([]Column, len(descs))
	for i, d := range descs {
		cols[i] = Column{Name: d.Str(1), Comment: d.Str(4)}
		entries, _ := d.Struct(2)[1].([]thrift.Fields)
		if len(entries) == 0 {
			return nil, fmt.Errorf("%w: column %q has no type", thrift.ErrProtocol, cols[i].Name)
		}
		cols[i].typeID, cols[i].Type = typeOf(entries[0])
	}
	return cols, nil
}

// typeOf reads a TTypeEntry.
func typeOf(e thrift.Fields) (int64, string) {
	switch {
	case e.Struct(2) != nil:
		return typeArray, "ARRAY"
	case e.Struct(3) != nil:
		return typeMap, "MAP"
	case e.Struct(4) != nil:
		return typeStruct, "STRUCT"
	case e.Struct(5) != nil:
		return typeUnion, "UNIONTYPE"
	case e.Struct(6) != nil:
		return typeUserDefined, e.Struct(6).Str(1)
	}
	p := e.Struct(1)
	id, _ := p.Int(1)
	name := fmt.Sprintf("TYPE_%d", id)
	if id >= 0 && id < int64(len(typeNames)) {
		name = typeNames[id]
	}
	q, _ := p.Struct(2)[1].(thrift.MapValue)
	qual := map[string]string{}
	for i, k := range q.Keys {
		kb, _ := k.([]byte)
		v, _ := q.Values[i].(thrift.Fields)
		if n, ok := v.Int(1); ok {
			qual[string(kb)] = strconv.FormatInt(n, 10)
		} else if s, ok := v[2].([]byte); ok {
			qual[string(kb)] = string(s)
		}
	}
	switch id {
	case typeDecimal:
		if p, ok := qual["precision"]; ok {
			name += "(" + p + "," + qual["scale"] + ")"
		}
	case typeVarchar, typeChar:
		if n, ok := qual["characterMaximumLength"]; ok {
			name += "(" + n + ")"
		}
	}
	return id, name
}

// column is one column of a fetched batch.
type column struct {
	kind  int16
	vals  any
	nulls []byte
	n     int
}

func readBatch(set thrift.Fields, want int) ([]column, int, error) {
	if set == nil {
		return nil, 0, nil
	}
	list, ok := set[3].([]thrift.Fields)
	if !ok {
		if _, compressed := set[4]; compressed {
			return nil, 0, errors.New("hive: the server sent its results compressed (hive.server2.thrift.resultset.serialize.in.tasks), which is not supported")
		}
		if rows, _ := set[2].([]thrift.Fields); len(rows) > 0 {
			return nil, 0, fmt.Errorf("%w: results by row, not by column", thrift.ErrProtocol)
		}
		return nil, 0, nil
	}
	if want > 0 && len(list) != want {
		return nil, 0, fmt.Errorf("%w: %d columns in the results, not %d", thrift.ErrProtocol, len(list), want)
	}
	cols := make([]column, len(list))
	rows := -1
	for i, u := range list {
		for k, v := range u {
			f, _ := v.(thrift.Fields)
			if f == nil || k < 1 || k > 8 {
				continue
			}
			cols[i] = column{kind: k, vals: f[1], nulls: f.Bytes(2)}
		}
		if cols[i].kind == 0 {
			return nil, 0, fmt.Errorf("%w: column %d has no values", thrift.ErrProtocol, i)
		}
		cols[i].n = length(cols[i].vals)
		if cols[i].n < 0 {
			return nil, 0, fmt.Errorf("%w: column %d has values of the wrong type", thrift.ErrProtocol, i)
		}
		if rows >= 0 && cols[i].n != rows {
			return nil, 0, fmt.Errorf("%w: columns of different lengths", thrift.ErrProtocol)
		}
		rows = cols[i].n
	}
	return cols, max(rows, 0), nil
}

func length(v any) int {
	switch v := v.(type) {
	case []bool:
		return len(v)
	case []int8:
		return len(v)
	case []int16:
		return len(v)
	case []int32:
		return len(v)
	case []int64:
		return len(v)
	case []float64:
		return len(v)
	case [][]byte:
		return len(v)
	case nil:
		return 0
	}
	return -1
}

// Timestamps and dates come as text, in the session's time zone for
// Spark and as written for Hive; they are read as UTC wall clocks.
const (
	timestampLayout = "2006-01-02 15:04:05.999999999"
	dateLayout      = "2006-01-02"
)

func (col *column) value(c *Column, i int) (any, error) {
	if i/8 < len(col.nulls) && col.nulls[i/8]&(1<<(i%8)) != 0 {
		return nil, nil
	}
	switch v := col.vals.(type) {
	case []bool:
		return v[i], nil
	case []int8:
		return int64(v[i]), nil
	case []int16:
		return int64(v[i]), nil
	case []int32:
		return int64(v[i]), nil
	case []int64:
		return v[i], nil
	case []float64:
		return v[i], nil
	case [][]byte:
		if col.kind == 8 {
			return v[i], nil
		}
		s := string(v[i])
		switch c.typeID {
		case typeTimestamp:
			t, err := time.Parse(timestampLayout, s)
			if err != nil {
				return nil, fmt.Errorf("hive: column %q: %q is not a timestamp", c.Name, s)
			}
			return t, nil
		case typeDate:
			t, err := time.Parse(dateLayout, s)
			if err != nil {
				return nil, fmt.Errorf("hive: column %q: %q is not a date", c.Name, s)
			}
			return t, nil
		case typeNull:
			return nil, nil
		}
		return s, nil
	}
	return nil, fmt.Errorf("%w: column %q", thrift.ErrProtocol, c.Name)
}

// Rows is a statement's results, fetched in batches as Next needs them.
// Close it, or read it to the end, before using its connection again.
type Rows struct {
	c       *Conn
	ctx     context.Context
	op      *operation
	columns []Column
	release func()

	batch []column
	n, i  int
	row   []any
	done  bool
	err   error
	open  bool
}

// Columns describes the result columns.
func (r *Rows) Columns() []Column { return r.columns }

// Next moves to the next row, fetching a batch if it needs one, and
// reports whether there is one. When it returns false, check Err.
func (r *Rows) Next() bool {
	if !r.open || r.err != nil {
		return false
	}
	for {
		r.i++
		if r.i < r.n {
			if r.row == nil {
				r.row = make([]any, len(r.columns))
			}
			for j := range r.columns {
				v, err := r.batch[j].value(&r.columns[j], r.i)
				if err != nil {
					r.fail(err)
					return false
				}
				r.row[j] = v
			}
			return true
		}
		if r.done {
			r.Close()
			return false
		}
		if err := r.fetch(); err != nil {
			r.fail(err)
			return false
		}
	}
}

func (r *Rows) fail(err error) {
	r.err = err
	r.Close()
}

func (r *Rows) fetch() error {
	if err := r.ctx.Err(); err != nil {
		return err
	}
	resp, err := r.c.call(r.ctx, "FetchResults", func(w *thrift.Writer) {
		w.Field(thrift.Struct, 1)
		r.op.write(w)
		w.Field(thrift.I32, 2)
		w.I32(0) // FETCH_NEXT
		w.Field(thrift.I64, 3)
		w.I64(r.c.config.fetchSize())
		w.FieldStop()
	})
	if err != nil {
		return err
	}
	cols, n, err := readBatch(resp.Struct(3), len(r.columns))
	if err != nil {
		return err
	}
	r.batch, r.n, r.i = cols, n, -1
	// Hive's hasMoreRows is false even with rows to come, so the end is a
	// fetch that finds none.
	r.done = n == 0
	return nil
}

// Values is the current row's values: nil for NULL, bool, int64 for the
// integer types, float64 for FLOAT and DOUBLE, string for STRING, CHAR,
// VARCHAR, DECIMAL, the intervals and the complex types (which come as
// JSON text), time.Time for TIMESTAMP and DATE, and []byte for BINARY.
// The slice is reused by Next.
func (r *Rows) Values() []any { return r.row }

// Scan copies the current row's values into dest, which take pointers to
// the types Values returns, to integer and float types the values fit, to
// string, or to sql.Scanner.
func (r *Rows) Scan(dest ...any) error {
	if r.row == nil || r.i >= r.n {
		return errors.New("hive: Scan without a row")
	}
	if len(dest) != len(r.row) {
		return fmt.Errorf("hive: Scan has %d destinations for %d columns", len(dest), len(r.row))
	}
	for i, d := range dest {
		if err := assign(d, r.row[i]); err != nil {
			return fmt.Errorf("hive: column %q: %w", r.columns[i].Name, err)
		}
	}
	return nil
}

// Err is the error that ended Next, if any.
func (r *Rows) Err() error { return r.err }

// Close closes the statement on the server and frees the connection.
func (r *Rows) Close() error {
	if !r.open {
		return nil
	}
	r.open = false
	r.c.closeOperation(r.ctx, r.op)
	r.c.busy = nil
	r.batch = nil
	if r.release != nil {
		r.release()
		r.release = nil
	}
	return nil
}

// closeOperation closes an operation, even if ctx is done, unless the
// connection is broken: then the server ends the session, and its
// operations with it, when the connection closes.
func (c *Conn) closeOperation(ctx context.Context, op *operation) {
	if op == nil || c.t.broken() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _ = c.call(ctx, "CloseOperation", func(w *thrift.Writer) {
		w.Field(thrift.Struct, 1)
		op.write(w)
		w.FieldStop()
	})
}

func (c *Conn) cancelOperation(ctx context.Context, op *operation) {
	if c.t.broken() != nil {
		return
	}
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 5*time.Second)
	defer cancel()
	_, _ = c.call(ctx, "CancelOperation", func(w *thrift.Writer) {
		w.Field(thrift.Struct, 1)
		op.write(w)
		w.FieldStop()
	})
}

var stateNames = map[int64]string{
	stateCanceled: "was cancelled", stateClosed: "was closed", stateError: "failed",
	stateUnknown: "is in an unknown state", stateTimedOut: "timed out",
}

// wait polls an operation until it finishes. If ctx is done first, it
// cancels and closes the operation.
func (c *Conn) wait(ctx context.Context, op *operation) error {
	delay := time.Duration(0)
	for {
		if err := ctx.Err(); err != nil {
			c.cancelOperation(ctx, op)
			c.closeOperation(ctx, op)
			return err
		}
		resp, err := c.call(ctx, "GetOperationStatus", func(w *thrift.Writer) {
			w.Field(thrift.Struct, 1)
			op.write(w)
			w.FieldStop()
		})
		if err != nil {
			if ctx.Err() != nil {
				c.cancelOperation(ctx, op)
			}
			c.closeOperation(ctx, op)
			return err
		}
		state, _ := resp.Int(2)
		switch state {
		case stateFinished:
			if v, ok := resp[9].(bool); ok {
				op.hasResult = v
			}
			return nil
		case stateCanceled, stateClosed, stateError, stateUnknown, stateTimedOut:
			e := &Error{SQLState: resp.Str(3), Message: trim(strings.TrimSpace(resp.Str(5)))}
			if n, ok := resp.Int(4); ok {
				e.Code = int32(n)
			}
			if e.Message == "" {
				e.Message = "the statement " + stateNames[state]
			}
			c.closeOperation(ctx, op)
			return e
		}
		// Hive holds the call until the statement finishes or a few
		// seconds pass; the Spark Thrift Server answers at once.
		if delay > 0 {
			t := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				t.Stop()
				continue
			case <-t.C:
			}
		}
		delay = min(max(2*delay, 5*time.Millisecond), 250*time.Millisecond)
	}
}

// operate runs a call that starts an operation, waits for it and opens
// its results. release, if set, is called when the results are closed,
// or now if there are none or it fails.
func (c *Conn) operate(ctx context.Context, method string, req func(w *thrift.Writer), release func()) (*Rows, error) {
	done := func() {
		if release != nil {
			release()
		}
	}
	if err := c.ready(); err != nil {
		done()
		return nil, err
	}
	resp, err := c.call(ctx, method, req)
	if err != nil {
		done()
		return nil, err
	}
	op, err := readOperation(resp.Struct(2))
	if err != nil {
		done()
		return nil, err
	}
	if err := c.wait(ctx, &op); err != nil {
		done()
		return nil, err
	}
	r := &Rows{c: c, ctx: ctx, op: &op, release: release, i: -1, open: true}
	if !op.hasResult {
		r.done = true
		r.Close()
		return r, nil
	}
	meta, err := c.call(ctx, "GetResultSetMetadata", func(w *thrift.Writer) {
		w.Field(thrift.Struct, 1)
		op.write(w)
		w.FieldStop()
	})
	if err == nil {
		r.columns, err = readColumns(meta.Struct(2))
	}
	if err != nil {
		r.open = false
		c.closeOperation(ctx, &op)
		done()
		return nil, err
	}
	c.busy = r
	return r, nil
}

// Query runs a statement and returns its results. Arguments replace ?
// placeholders as SQL literals; see Literal.
func (c *Conn) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	return c.query(ctx, query, args, nil)
}

func (c *Conn) query(ctx context.Context, query string, args []any, release func()) (*Rows, error) {
	stmt, err := Bind(query, args...)
	if err != nil {
		if release != nil {
			release()
		}
		return nil, err
	}
	return c.operate(ctx, "ExecuteStatement", func(w *thrift.Writer) {
		c.writeSession(w)
		w.Field(thrift.String, 2)
		w.String(stmt)
		w.Field(thrift.Bool, 4)
		w.Bool(true) // runAsync
		w.FieldStop()
	}, release)
}

// Exec runs a statement that returns no rows, or whose rows are not
// wanted.
func (c *Conn) Exec(ctx context.Context, query string, args ...any) error {
	rows, err := c.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	return rows.Close()
}

// pattern writes an optional string field, left out if empty.
func pattern(w *thrift.Writer, id int16, s string) {
	if s != "" {
		w.Field(thrift.String, id)
		w.String(s)
	}
}

// Schemas lists the databases whose names match a pattern, % and _ as in
// LIKE; empty matches all. The columns are TABLE_SCHEM and TABLE_CATALOG.
func (c *Conn) Schemas(ctx context.Context, schemaPattern string) (*Rows, error) {
	return c.schemas(ctx, schemaPattern, nil)
}

func (c *Conn) schemas(ctx context.Context, schemaPattern string, release func()) (*Rows, error) {
	return c.operate(ctx, "GetSchemas", func(w *thrift.Writer) {
		c.writeSession(w)
		pattern(w, 3, schemaPattern)
		w.FieldStop()
	}, release)
}

// Tables lists tables and views, as JDBC's getTables does: TABLE_CAT,
// TABLE_SCHEM, TABLE_NAME, TABLE_TYPE and REMARKS among the columns.
// types, such as TABLE or VIEW, narrows the list if given.
func (c *Conn) Tables(ctx context.Context, schemaPattern, tablePattern string, types ...string) (*Rows, error) {
	return c.tables(ctx, schemaPattern, tablePattern, types, nil)
}

func (c *Conn) tables(ctx context.Context, schemaPattern, tablePattern string, types []string, release func()) (*Rows, error) {
	return c.operate(ctx, "GetTables", func(w *thrift.Writer) {
		c.writeSession(w)
		pattern(w, 3, schemaPattern)
		pattern(w, 4, tablePattern)
		if len(types) > 0 {
			w.Field(thrift.List, 5)
			w.ListBegin(thrift.String, len(types))
			for _, t := range types {
				w.String(t)
			}
		}
		w.FieldStop()
	}, release)
}

// TableColumns lists columns, as JDBC's getColumns does: TABLE_SCHEM,
// TABLE_NAME, COLUMN_NAME, TYPE_NAME, ORDINAL_POSITION and more.
func (c *Conn) TableColumns(ctx context.Context, schemaPattern, tablePattern, columnPattern string) (*Rows, error) {
	return c.tableColumns(ctx, schemaPattern, tablePattern, columnPattern, nil)
}

func (c *Conn) tableColumns(ctx context.Context, schemaPattern, tablePattern, columnPattern string, release func()) (*Rows, error) {
	return c.operate(ctx, "GetColumns", func(w *thrift.Writer) {
		c.writeSession(w)
		pattern(w, 3, schemaPattern)
		pattern(w, 4, tablePattern)
		pattern(w, 5, columnPattern)
		w.FieldStop()
	}, release)
}
