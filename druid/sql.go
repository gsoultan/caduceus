// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"math"
	"net/http"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/cell"
)

// Column is a result column: its name, its Druid type such as LONG or
// ARRAY<STRING>, and its SQL type such as BIGINT or TIMESTAMP.
type Column struct {
	Name    string
	Type    string
	SQLType string
}

// ErrTruncated is a result that ended before Druid said it was complete,
// as when a query fails after sending rows.
var ErrTruncated = errors.New("druid: the results were cut short")

// parameter is a SQL query's parameter as Druid takes it.
type parameter struct {
	Type  string `json:"type"`
	Value any    `json:"value"`
}

func parameters(args []any) ([]parameter, error) {
	out := make([]parameter, len(args))
	for i, a := range args {
		p, err := toParameter(a)
		if err != nil {
			return nil, fmt.Errorf("druid: parameter %d: %w", i+1, err)
		}
		out[i] = p
	}
	return out, nil
}

func toParameter(a any) (parameter, error) {
	switch v := a.(type) {
	case nil:
		return parameter{Type: "VARCHAR", Value: nil}, nil
	case string:
		return parameter{"VARCHAR", v}, nil
	case bool:
		return parameter{"BOOLEAN", v}, nil
	case int, int8, int16, int32, int64, uint8, uint16, uint32:
		return parameter{"BIGINT", v}, nil
	case uint, uint64:
		if reflect.ValueOf(v).Uint() > math.MaxInt64 {
			return parameter{}, fmt.Errorf("%v overflows BIGINT", v)
		}
		return parameter{"BIGINT", v}, nil
	case float32:
		return toParameter(float64(v))
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return parameter{}, fmt.Errorf("%v cannot be sent", v)
		}
		return parameter{"DOUBLE", v}, nil
	case time.Time:
		// Druid takes a TIMESTAMP parameter as milliseconds since the epoch.
		return parameter{"TIMESTAMP", v.UnixMilli()}, nil
	case []string:
		return parameter{"ARRAY", v}, nil
	case []int64:
		return parameter{"ARRAY", v}, nil
	case []float64:
		return parameter{"ARRAY", v}, nil
	}
	return parameter{}, fmt.Errorf("cannot send a %T", a)
}

func queryID() string {
	var b [16]byte
	_, _ = rand.Read(b[:])
	return "caduceus-" + hex.EncodeToString(b[:])
}

func (c *Client) sqlBody(query string, args []any, ctxValues map[string]any) (map[string]any, error) {
	params, err := parameters(args)
	if err != nil {
		return nil, err
	}
	context := maps.Clone(c.config.Context)
	if context == nil {
		context = map[string]any{}
	}
	maps.Copy(context, ctxValues)
	body := map[string]any{"query": query, "context": context}
	if len(params) > 0 {
		body["parameters"] = params
	}
	return body, nil
}

// QueryOptions are a query's own context entries, such as sqlTimeZone,
// timeout or useCache, on top of the client's.
type QueryOptions struct {
	Context map[string]any
}

// Query runs a SQL query and streams its rows. Arguments replace ?
// markers: strings, numbers, booleans, time.Time and slices for arrays.
// Closing the rows before the end, or cancelling ctx, cancels the query on
// Druid.
func (c *Client) Query(ctx context.Context, query string, args ...any) (*Rows, error) {
	return c.QueryWith(ctx, query, nil, args...)
}

// QueryWith is Query with options.
func (c *Client) QueryWith(ctx context.Context, query string, opts *QueryOptions, args ...any) (*Rows, error) {
	var extra map[string]any
	if opts != nil {
		extra = opts.Context
	}
	body, err := c.sqlBody(query, args, extra)
	if err != nil {
		return nil, err
	}
	context := body["context"].(map[string]any)
	id, ok := context["sqlQueryId"].(string)
	if !ok || id == "" {
		id = queryID()
		context["sqlQueryId"] = id
	}
	if _, set := context["sqlStringifyArrays"]; !set {
		// Arrays as arrays, not as their JSON in a string.
		context["sqlStringifyArrays"] = false
	}
	body["resultFormat"] = "arrayLines"
	body["header"] = true
	body["typesHeader"] = true
	body["sqlTypesHeader"] = true
	resp, err := c.send(ctx, http.MethodPost, "/druid/v2/sql", body)
	if err != nil {
		return nil, err
	}
	r := &Rows{c: c, ctx: ctx, id: id, body: resp.Body, open: true}
	if h := resp.Header.Get("X-Druid-SQL-Query-Id"); h != "" {
		r.id = h
	}
	r.lines = bufio.NewReaderSize(resp.Body, 64<<10)
	if err := r.readHeader(); err != nil {
		r.Close()
		return nil, err
	}
	return r, nil
}

// Exec runs a statement and discards its rows, such as SET or a query run
// for its side effects; for ingestion, use SubmitSQLTask.
func (c *Client) Exec(ctx context.Context, query string, args ...any) error {
	rows, err := c.Query(ctx, query, args...)
	if err != nil {
		return err
	}
	for rows.Next() {
	}
	return rows.Close()
}

// Cancel cancels a running SQL query by its id.
func (c *Client) Cancel(ctx context.Context, queryID string) error {
	return c.do(ctx, http.MethodDelete, "/druid/v2/sql/"+url.PathEscape(queryID), nil, nil)
}

// Rows are a SQL query's rows, read as they arrive. Rows are not safe for
// concurrent use.
type Rows struct {
	c       *Client
	ctx     context.Context
	id      string
	body    io.ReadCloser
	lines   *bufio.Reader
	columns []Column
	// cells are the current row's values, decoded as codes say, and row the
	// same as Values gives them. Once Values is called, boxing is set and
	// Next fills row for every row; until then, Scan copies from cells and
	// row is not built. The cells alias line, a copy of the row's JSON, and
	// scratch, the text that had to be unescaped.
	cells   []cell.Cell
	codes   []code
	line    []byte
	scratch []byte
	row     []any
	hasRow  bool
	boxing  bool
	err     error
	open    bool
	done    bool
	// long holds a row longer than the read buffer.
	long []byte
	// toks are the current row's values, as JSON.
	toks [][]byte
}

// line reads one line of the response, without its newline, refusing one
// past the client's MaxRowSize.
func (r *Rows) readLine() ([]byte, error) {
	chunk, err := r.lines.ReadSlice('\n')
	if err == nil && len(chunk) <= r.c.maxRow {
		// The usual case: the line is whole in the read buffer.
		return chunk[:len(chunk)-1], nil
	}
	buf := append(r.long[:0], chunk...)
	for {
		if len(buf) > r.c.maxRow {
			return nil, fmt.Errorf("druid: a row longer than %d bytes", r.c.maxRow)
		}
		if err == nil {
			r.long = buf
			return bytes.TrimSuffix(buf, []byte{'\n'}), nil
		}
		if errors.Is(err, bufio.ErrBufferFull) {
			chunk, err = r.lines.ReadSlice('\n')
			buf = append(buf, chunk...)
			continue
		}
		if errors.Is(err, io.EOF) {
			if len(buf) == 0 {
				return nil, io.EOF
			}
			r.long = buf
			return buf, nil
		}
		return nil, err
	}
}

func (r *Rows) readErr(err error) error {
	if ctxErr := r.ctx.Err(); ctxErr != nil {
		return ctxErr
	}
	if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
		return ErrTruncated
	}
	var ce *ConnError
	if errors.As(err, &ce) || strings.HasPrefix(err.Error(), "druid: ") {
		return err
	}
	return &ConnError{Err: err}
}

func (r *Rows) readHeader() error {
	var headers [3][]string
	for i := range headers {
		line, err := r.readLine()
		if err != nil {
			return r.readErr(err)
		}
		if err := json.Unmarshal(line, &headers[i]); err != nil {
			return fmt.Errorf("druid: decoding the header: %w", err)
		}
	}
	if len(headers[1]) != len(headers[0]) || len(headers[2]) != len(headers[0]) {
		return fmt.Errorf("druid: the header has %d names, %d types and %d SQL types", len(headers[0]), len(headers[1]), len(headers[2]))
	}
	r.columns = make([]Column, len(headers[0]))
	r.codes = make([]code, len(headers[0]))
	for i := range r.columns {
		r.columns[i] = Column{Name: headers[0][i], Type: headers[1][i], SQLType: headers[2][i]}
		r.codes[i] = codeOf(r.columns[i])
	}
	return nil
}

// Next reads the next row. It returns false at the end, or on an error,
// which Err returns.
func (r *Rows) Next() bool {
	if !r.open || r.err != nil {
		return false
	}
	line, err := r.readLine()
	if err != nil {
		r.err = r.readErr(err)
		r.Close()
		return false
	}
	if len(bytes.TrimSpace(line)) == 0 {
		// The blank line that says the results are complete.
		r.done = true
		r.Close()
		return false
	}
	// The cells alias the row, which the reader's buffer holds only until
	// the next read: the row is copied, so that they outlive it.
	r.line = append(r.line[:0], line...)
	toks, err := splitRow(r.line, r.toks[:0])
	r.toks = toks
	if err != nil {
		r.err = err
		r.Close()
		return false
	}
	if len(toks) != len(r.columns) {
		r.err = fmt.Errorf("druid: a row has %d values for %d columns", len(toks), len(r.columns))
		r.Close()
		return false
	}
	if cap(r.cells) < len(toks) {
		r.cells = make([]cell.Cell, len(toks))
	}
	r.cells = r.cells[:len(toks)]
	r.scratch = r.scratch[:0]
	r.hasRow = true
	for i, tok := range toks {
		if err := decodeCell(&r.cells[i], r.columns[i], r.codes[i], tok, &r.scratch); err != nil {
			r.err = fmt.Errorf("druid: column %s: %w", r.columns[i].Name, err)
			r.Close()
			return false
		}
	}
	if r.boxing {
		r.box()
	}
	return true
}

// box sets row to the current row's values.
func (r *Rows) box() {
	if cap(r.row) < len(r.cells) {
		r.row = make([]any, len(r.cells))
	}
	r.row = r.row[:len(r.cells)]
	for i := range r.cells {
		r.row[i] = r.cells[i].Value()
	}
}

// Columns are the result's columns.
func (r *Rows) Columns() []Column { return r.columns }

// QueryID is the query's id, which Cancel takes.
func (r *Rows) QueryID() string { return r.id }

// Values are the current row's values: int64 for the integer types,
// float64 for the others, bool, string, time.Time for TIMESTAMP and DATE,
// []any for arrays, and JSON-decoded values for complex types. The slice
// is reused by Next.
//
// The values are boxed into the slice only for a caller that asks for
// them: once Values is called, Next fills the slice for every row after,
// which costs an allocation for most values. Scan, which copies into typed
// destinations, costs none.
func (r *Rows) Values() []any {
	if !r.hasRow {
		return r.row
	}
	if !r.boxing {
		r.boxing = true
		r.box()
	}
	return r.row
}

// Scan copies the current row into dest, one per column: *any, *string,
// the integer and float pointers, *bool, *time.Time, a sql.Scanner, or a
// pointer to a pointer for NULL.
//
// A destination of a value's own Go type, such as *int64 for a BIGINT,
// *float64 for a DOUBLE, *string for a VARCHAR, *time.Time for a
// TIMESTAMP, or the sql.Null type of one, is set without boxing the value,
// so scanning a row allocates nothing but the strings it copies out. A
// *sql.RawBytes takes a VARCHAR into the bytes it already holds,
// allocating nothing once it has grown; NULL makes it nil.
func (r *Rows) Scan(dest ...any) error {
	if !r.hasRow {
		return errors.New("druid: Scan called without a row")
	}
	if len(dest) != len(r.cells) {
		return fmt.Errorf("druid: Scan got %d destinations for %d columns", len(dest), len(r.cells))
	}
	for i, d := range dest {
		if r.cells[i].Scan(d) {
			continue
		}
		var v any
		if r.boxing {
			v = r.row[i]
		} else {
			v = r.cells[i].Value()
		}
		if err := assign(d, v); err != nil {
			return fmt.Errorf("druid: column %s: %w", r.columns[i].Name, err)
		}
	}
	return nil
}

// Err is the error that ended the rows, if any.
func (r *Rows) Err() error { return r.err }

// Close closes the rows, cancelling the query on Druid if its rows were not
// all read. It is safe to call more than once.
func (r *Rows) Close() error {
	if !r.open {
		return r.err
	}
	r.open = false
	r.body.Close()
	if !r.done {
		// Cancel on Druid too: closing the connection may not stop it.
		ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		_ = r.c.Cancel(ctx, r.id)
		cancel()
	}
	return r.err
}

// convert turns a JSON value into its Go form by the column's type.
func convert(col Column, v any) (any, error) {
	if v == nil {
		return nil, nil
	}
	switch col.SQLType {
	case "TIMESTAMP", "DATE":
		switch t := v.(type) {
		case string:
			return time.Parse(time.RFC3339Nano, t)
		case json.Number:
			ms, err := t.Int64()
			if err != nil {
				return nil, err
			}
			return time.UnixMilli(ms).UTC(), nil
		}
	case "BIGINT", "INTEGER", "SMALLINT", "TINYINT":
		if n, ok := v.(json.Number); ok {
			return strconv.ParseInt(string(n), 10, 64)
		}
	case "DOUBLE", "FLOAT", "REAL", "DECIMAL":
		return toFloat(v)
	case "BOOLEAN":
		switch b := v.(type) {
		case bool:
			return b, nil
		case json.Number:
			return b != "0", nil
		}
	case "VARCHAR", "CHAR":
		switch s := v.(type) {
		case string:
			return s, nil
		case json.Number:
			return string(s), nil
		}
	case "ARRAY":
		if s, ok := v.(string); ok {
			// sqlStringifyArrays, set by the caller.
			return s, nil
		}
		items, ok := v.([]any)
		if !ok {
			break
		}
		elem := strings.TrimSuffix(strings.TrimPrefix(col.Type, "ARRAY<"), ">")
		out := make([]any, len(items))
		for i, item := range items {
			switch n := item.(type) {
			case json.Number:
				if elem == "LONG" {
					x, err := strconv.ParseInt(string(n), 10, 64)
					if err != nil {
						return nil, err
					}
					out[i] = x
				} else {
					f, err := strconv.ParseFloat(string(n), 64)
					if err != nil {
						return nil, err
					}
					out[i] = f
				}
			default:
				out[i] = item
			}
		}
		return out, nil
	default:
		// OTHER, for complex types such as COMPLEX<json>, comes as JSON
		// decoded it.
		return v, nil
	}
	return nil, fmt.Errorf("unexpected %T for %s", v, col.SQLType)
}

func toFloat(v any) (any, error) {
	switch f := v.(type) {
	case json.Number:
		return strconv.ParseFloat(string(f), 64)
	case string:
		switch f {
		case "NaN":
			return math.NaN(), nil
		case "Infinity":
			return math.Inf(1), nil
		case "-Infinity":
			return math.Inf(-1), nil
		}
	}
	return nil, fmt.Errorf("unexpected %T for a float", v)
}

// ErrNull is a NULL scanned into a destination that cannot hold one.
var ErrNull = errors.New("cannot scan NULL into a non-pointer destination")

var timeType = reflect.TypeFor[time.Time]()

func assign(dest, v any) error {
	switch d := dest.(type) {
	case nil:
		return errors.New("destination is nil")
	case *any:
		*d = v
		return nil
	case sql.Scanner:
		return d.Scan(v)
	}
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return fmt.Errorf("destination %T is not a non-nil pointer", dest)
	}
	return assignValue(rv.Elem(), v)
}

func assignValue(d reflect.Value, v any) error {
	if d.Kind() == reflect.Pointer {
		if v == nil {
			d.SetZero()
			return nil
		}
		p := reflect.New(d.Type().Elem())
		if err := assignValue(p.Elem(), v); err != nil {
			return err
		}
		d.Set(p)
		return nil
	}
	if v == nil {
		if d.Kind() == reflect.Interface {
			d.SetZero()
			return nil
		}
		return ErrNull
	}
	if d.Type() == timeType {
		if t, ok := v.(time.Time); ok {
			d.Set(reflect.ValueOf(t))
			return nil
		}
		return fmt.Errorf("cannot scan %T into time.Time", v)
	}
	switch d.Kind() {
	case reflect.String:
		switch x := v.(type) {
		case string:
			d.SetString(x)
		case int64:
			d.SetString(strconv.FormatInt(x, 10))
		case float64:
			d.SetString(strconv.FormatFloat(x, 'g', -1, 64))
		case bool:
			d.SetString(strconv.FormatBool(x))
		case time.Time:
			d.SetString(x.Format(time.RFC3339Nano))
		default:
			return fmt.Errorf("cannot scan %T into %s", v, d.Type())
		}
		return nil
	case reflect.Int, reflect.Int8, reflect.Int16, reflect.Int32, reflect.Int64:
		n, ok := v.(int64)
		if !ok {
			return fmt.Errorf("cannot scan %T into %s", v, d.Type())
		}
		if d.OverflowInt(n) {
			return fmt.Errorf("%d overflows %s", n, d.Type())
		}
		d.SetInt(n)
		return nil
	case reflect.Uint, reflect.Uint8, reflect.Uint16, reflect.Uint32, reflect.Uint64:
		n, ok := v.(int64)
		if !ok || n < 0 || d.OverflowUint(uint64(n)) {
			return fmt.Errorf("cannot scan %v into %s", v, d.Type())
		}
		d.SetUint(uint64(n))
		return nil
	case reflect.Float32, reflect.Float64:
		switch x := v.(type) {
		case float64:
			d.SetFloat(x)
		case int64:
			d.SetFloat(float64(x))
		default:
			return fmt.Errorf("cannot scan %T into %s", v, d.Type())
		}
		return nil
	case reflect.Bool:
		if b, ok := v.(bool); ok {
			d.SetBool(b)
			return nil
		}
	}
	if rv := reflect.ValueOf(v); rv.Type().AssignableTo(d.Type()) {
		d.Set(rv)
		return nil
	}
	return fmt.Errorf("cannot scan %T into %s", v, d.Type())
}
