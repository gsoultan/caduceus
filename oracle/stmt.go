// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"database/sql/driver"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"strconv"
	"strings"
	"time"
)

// Column describes a column of a query's result.
type Column struct {
	Name     string
	Type     int // the Oracle type code
	TypeName string
	// Size is the column's maximum length in bytes, for the types that have
	// one.
	Size      int
	Precision int
	Scale     int // -127 for a FLOAT; 0 otherwise when not a NUMBER
	Nullable  bool

	flag        byte
	contFlag    uint64
	toid        []byte
	version     int
	charset     int
	charsetForm int
	charLen     int
	defineType  int // the type the column is fetched as, when redefined
}

// DatabaseTypeName returns the column's type as SQL names it.
func (c *Column) DatabaseTypeName() string {
	switch c.Type {
	case typeVarchar:
		if c.charsetForm == 2 {
			return "NVARCHAR2"
		}
		return "VARCHAR2"
	case typeChar:
		if c.charsetForm == 2 {
			return "NCHAR"
		}
		return "CHAR"
	case typeNumber:
		if c.Scale == -127 && c.Precision != 0 {
			return "FLOAT"
		}
		return "NUMBER"
	case typeLong:
		return "LONG"
	case typeROWID:
		return "ROWID"
	case typeUROWID:
		return "UROWID"
	case typeDate:
		return "DATE"
	case typeRaw:
		return "RAW"
	case typeLongRaw:
		return "LONG RAW"
	case typeBinaryFloat:
		return "BINARY_FLOAT"
	case typeBinaryDouble:
		return "BINARY_DOUBLE"
	case typeCLOB:
		if c.charsetForm == 2 {
			return "NCLOB"
		}
		return "CLOB"
	case typeBLOB:
		return "BLOB"
	case typeBFILE:
		return "BFILE"
	case typeJSON:
		return "JSON"
	case typeVector:
		return "VECTOR"
	case typeTimestamp, typeTimestampDTY:
		return "TIMESTAMP"
	case typeTimestampTZ, typeTimestampTZD:
		return "TIMESTAMP WITH TIME ZONE"
	case typeTimestampLTZ, typeTimestampLZD:
		return "TIMESTAMP WITH LOCAL TIME ZONE"
	case typeIntervalYM, typeIntervalYMD:
		return "INTERVAL YEAR TO MONTH"
	case typeIntervalDS, typeIntervalDSD:
		return "INTERVAL DAY TO SECOND"
	case typeBoolean:
		return "BOOLEAN"
	case typeObject:
		return c.TypeName
	case typeRefCursor:
		return "REF CURSOR"
	}
	return strconv.Itoa(c.Type)
}

// Result is what a statement that returns no rows reports.
type Result struct {
	// RowsAffected is the number of rows the statement inserted, updated,
	// deleted or merged.
	RowsAffected int64
}

// Out is an OUT or IN OUT argument of a PL/SQL block: Dest is a pointer
// the value is written to. With In set, the pointer's value is also sent.
type Out struct {
	Dest any
	In   bool
	// Size is the maximum length of a string or []byte value; zero means
	// 32767.
	Size int
}

type kind int

const (
	kindOther kind = iota
	kindQuery
	kindDML
	kindPLSQL
)

// statementKind reads the first keyword, past comments and parentheses.
func statementKind(sql string) kind {
	s := sql
	for {
		s = strings.TrimLeft(s, " \t\r\n(")
		switch {
		case strings.HasPrefix(s, "--"):
			i := strings.IndexByte(s, '\n')
			if i < 0 {
				return kindOther
			}
			s = s[i+1:]
			continue
		case strings.HasPrefix(s, "/*"):
			i := strings.Index(s, "*/")
			if i < 0 {
				return kindOther
			}
			s = s[i+2:]
			continue
		}
		break
	}
	end := strings.IndexFunc(s, func(r rune) bool {
		return !(r >= 'a' && r <= 'z' || r >= 'A' && r <= 'Z')
	})
	if end < 0 {
		end = len(s)
	}
	switch strings.ToUpper(s[:end]) {
	case "SELECT", "WITH":
		return kindQuery
	case "INSERT", "UPDATE", "DELETE", "MERGE", "UPSERT":
		return kindDML
	case "BEGIN", "DECLARE", "CALL":
		return kindPLSQL
	}
	return kindOther
}

// bind is one argument as sent.
type bind struct {
	typ      byte
	flag     byte
	maxLen   int
	contFlag uint64
	charset  int
	form     byte
	charLen  int
	value    []byte
	null     bool
	out      *Out
}

func (c *Conn) maxVarchar() int {
	if rc := c.nego.runtimeCaps; len(rc) > 6 && rc[6]&4 != 0 {
		return 32767
	}
	return 4000
}

// encodeArg turns an argument into a bind.
func (c *Conn) encodeArg(v any) (bind, error) {
	b := bind{flag: 3, maxLen: 1}
	if o, ok := v.(Out); ok {
		v = &o
	}
	if o, ok := v.(*Out); ok {
		return c.encodeOut(o)
	}
	if vr, ok := v.(driver.Valuer); ok {
		if rv := reflect.ValueOf(v); rv.Kind() == reflect.Pointer && rv.IsNil() {
			v = nil
		} else {
			var err error
			if v, err = vr.Value(); err != nil {
				return b, err
			}
		}
	}
	for {
		rv := reflect.ValueOf(v)
		if rv.Kind() != reflect.Pointer {
			break
		}
		if rv.IsNil() {
			v = nil
			break
		}
		v = rv.Elem().Interface()
	}
	str := func(s string) (bind, error) {
		data, err := encodeString(s, c.nego.charset)
		if err != nil {
			return b, err
		}
		b.typ, b.contFlag, b.charset, b.form = typeVarchar, 16, c.nego.charset, 1
		b.value, b.maxLen, b.charLen = data, max(len(data), 1), len(data)
		if len(data) > c.maxVarchar() {
			b.typ = typeLongVarchar
		}
		return b, nil
	}
	num := func(s string) (bind, error) {
		data, err := encodeNumber(s)
		if err != nil {
			return b, err
		}
		b.typ, b.maxLen, b.value = typeNumber, 22, data
		return b, nil
	}
	switch x := v.(type) {
	case nil:
		b.typ, b.null = typeVarchar, true
		return b, nil
	case string:
		return str(x)
	case []byte:
		if x == nil {
			b.typ, b.null = typeRaw, true
			return b, nil
		}
		b.typ, b.value, b.maxLen = typeRaw, x, max(len(x), 1)
		if len(x) > c.maxVarchar() {
			b.typ = typeLongRaw
		}
		return b, nil
	case int:
		return num(strconv.FormatInt(int64(x), 10))
	case int8:
		return num(strconv.FormatInt(int64(x), 10))
	case int16:
		return num(strconv.FormatInt(int64(x), 10))
	case int32:
		return num(strconv.FormatInt(int64(x), 10))
	case int64:
		return num(strconv.FormatInt(x, 10))
	case uint:
		return num(strconv.FormatUint(uint64(x), 10))
	case uint8:
		return num(strconv.FormatUint(uint64(x), 10))
	case uint16:
		return num(strconv.FormatUint(uint64(x), 10))
	case uint32:
		return num(strconv.FormatUint(uint64(x), 10))
	case uint64:
		return num(strconv.FormatUint(x, 10))
	case float32:
		return c.encodeFloat(float64(x), 32)
	case float64:
		return c.encodeFloat(x, 64)
	case bool:
		if x {
			return num("1")
		}
		return num("0")
	case Number:
		return num(string(x))
	case *big.Int:
		return num(x.String())
	case *big.Float:
		return num(x.Text('g', -1))
	case *big.Rat:
		return num(x.FloatString(40))
	case time.Time:
		b.typ, b.maxLen, b.value = typeTimestampTZ, 13, encodeTimestampTZ(x, c.nego.serverTZVersion > 0 && c.nego.serverTZVersion != clientTZVersion)
		return b, nil
	}
	return b, fmt.Errorf("oracle: cannot send a %T", v)
}

func (c *Conn) encodeFloat(f float64, bits int) (bind, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return bind{typ: typeBinaryDouble, flag: 3, maxLen: 8, value: encodeBinaryDouble(f)}, nil
	}
	data, err := encodeNumber(strconv.FormatFloat(f, 'g', -1, bits))
	if err != nil {
		return bind{}, err
	}
	return bind{typ: typeNumber, flag: 3, maxLen: 22, value: data}, nil
}

// encodeOut turns an OUT argument into a bind sized for its destination.
func (c *Conn) encodeOut(o *Out) (bind, error) {
	rv := reflect.ValueOf(o.Dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() {
		return bind{}, errors.New("oracle: Out.Dest must be a non-nil pointer")
	}
	var b bind
	if o.In {
		var err error
		if b, err = c.encodeArg(rv.Elem().Interface()); err != nil {
			return b, err
		}
	} else {
		b = bind{flag: 3, null: true}
	}
	b.out = o
	size := o.Size
	if size <= 0 {
		size = 32767
	}
	t := rv.Type().Elem()
	for t.Kind() == reflect.Pointer {
		t = t.Elem()
	}
	switch {
	case t == reflect.TypeFor[time.Time]():
		b.typ, b.maxLen = typeTimestampTZ, 13
	case t == reflect.TypeFor[[]byte]():
		b.typ, b.maxLen = typeRaw, max(size, b.maxLen)
	case t == reflect.TypeFor[Number](), t.Kind() >= reflect.Int && t.Kind() <= reflect.Float64, t.Kind() == reflect.Bool:
		b.typ, b.maxLen = typeNumber, 22
	default: // strings, any
		b.typ, b.contFlag, b.charset, b.form = typeVarchar, 16, c.nego.charset, 1
		b.maxLen = max(size, b.maxLen)
		b.charLen = b.maxLen
	}
	return b, nil
}

// cursor is an executed statement's state on the server.
type cursor struct {
	c       *Conn
	id      int
	kind    kind
	columns []Column
	binds   []bind
	dirs    []byte // bind directions from the server: 32 in, 16 out, 48 both

	rows       [][]any // fetched and not yet read
	prev       []any   // the last row, for the values the server does not repeat
	bitvec     []byte  // the columns sent in the next row, if not all
	more       bool    // the server has more rows
	needDefine bool
	affected   int64
}

// exeOp flags.
const (
	opParse      = 0x1
	opBind       = 0x8
	opDefine     = 0x10
	opExecute    = 0x20
	opFetch      = 0x40
	opCommit     = 0x100
	opPLSQLBinds = 0x400
	opNotPLSQL   = 0x8000
	opPLSQL      = 0x40000
)

// execute sends the statement with its arguments and reads the reply. A
// query comes back described, with no rows yet.
func (c *Conn) execute(sql string, args []any) (*cursor, error) {
	k := statementKind(sql)
	cur := &cursor{c: c, kind: k}
	for _, a := range args {
		if na, ok := a.(NamedArg); ok {
			a = na.Value
		}
		b, err := c.encodeArg(a)
		if err != nil {
			return nil, err
		}
		cur.binds = append(cur.binds, b)
	}
	text, err := encodeString(sql, c.nego.charset)
	if err != nil {
		return nil, err
	}
	op := opParse | opExecute
	if len(cur.binds) > 0 {
		op |= opBind
		if k == kindPLSQL {
			op |= opPLSQLBinds
		}
	}
	if k == kindPLSQL {
		op |= opPLSQL
	} else {
		op |= opNotPLSQL
	}
	if !c.inTx && (k == kindDML || k == kindPLSQL) {
		op |= opCommit
	}
	t := c.t
	t.begin()
	c.piggybackClose()
	c.oall8(op, 0, text, cur, false)
	c.writeBindValues(cur)
	if err := t.send(); err != nil {
		return nil, c.broken(err)
	}
	err = c.readReply(cur.handle)
	if c.last != nil {
		cur.id = c.last.cursor
		cur.affected = c.last.rows
		cur.more = c.last.code == 0
	}
	if err != nil {
		cur.release()
		return nil, err
	}
	if k == kindQuery || len(cur.columns) > 0 {
		cur.affected = 0
		for _, col := range cur.columns {
			switch col.Type {
			case typeCLOB, typeBLOB, typeLong, typeLongRaw:
				cur.needDefine = true
			case typeBFILE, typeObject, typeJSON, typeVector, typeRefCursor:
				cur.release()
				return nil, fmt.Errorf("oracle: column %s is %s, which the driver cannot read; convert it in the query (for JSON, JSON_SERIALIZE; for a vector, VECTOR_SERIALIZE)", col.Name, col.DatabaseTypeName())
			}
		}
	}
	return cur, nil
}

// oall8 writes the all-in-one call: parse, bind, define, execute, fetch.
func (c *Conn) oall8(op int, rows int, text []byte, cur *cursor, define bool) {
	t := c.t
	parse := op&opParse != 0
	t.putBytes(3, 0x5e, 0)
	t.putUB(uint64(op))
	t.putUB(uint64(cur.id))
	if cur.id == 0 {
		t.putBytes(1)
	} else {
		t.putBytes(0)
	}
	if parse {
		t.putUB(uint64(len(text)))
		t.putBytes(1)
	} else {
		t.putBytes(0, 1)
	}
	t.putUB(13)
	t.putBytes(0, 0)
	if op&opFetch == 0 && op&opExecute != 0 && parse && cur.kind == kindQuery {
		t.putBytes(0)
		t.putUB(uint64(c.prefetch))
	} else {
		t.putBytes(0, 0)
	}
	t.putUB(0x3fffffff) // the longest LONG value fetched
	if len(cur.binds) > 0 && !define {
		t.putBytes(1)
		t.putUB(uint64(len(cur.binds)))
	} else {
		t.putBytes(0, 0)
	}
	t.putBytes(0, 0, 0, 0, 0)
	if define {
		t.putBytes(1)
		t.putUB(uint64(len(cur.columns)))
	} else {
		t.putBytes(0, 0)
	}
	v := t.ttcVersion
	if v >= 4 {
		t.putBytes(0, 0, 1)
	}
	if v >= 5 {
		t.putBytes(0, 0, 0, 0, 0)
	}
	if v >= 7 {
		t.putBytes(0, 0, 0)
	}
	if v >= 8 {
		t.putBytes(0, 0, 0, 0, 0)
	}
	if v >= 9 {
		t.putBytes(0, 0)
	}
	if parse {
		t.putCLR(text)
	}
	var al8i4 [13]uint64
	if parse {
		al8i4[0] = 1
	}
	switch cur.kind {
	case kindQuery:
		if !parse {
			al8i4[1] = uint64(rows)
		}
		al8i4[7] = 1
	default:
		al8i4[1] = 1
	}
	if op&opExecute != 0 {
		al8i4[9] = 0x8000
	}
	for _, x := range al8i4 {
		t.putUB(x)
	}
	if define {
		for _, col := range cur.columns {
			c.putTypeInfo(byte(col.defineType), 3, 0, 0, col.defineLen(), 0, col.defineContFlag(), col.toid,
				col.version, col.charset, byte(col.charsetForm), 0)
		}
		return
	}
	for _, b := range cur.binds {
		c.putTypeInfo(b.typ, b.flag, 0, 0, b.maxLen, 0, b.contFlag, nil, 0, b.charset, b.form, b.charLen)
	}
}

func (c *Conn) putTypeInfo(typ, flag, precision, scale byte, maxLen, arrayLen int, contFlag uint64, toid []byte,
	version, charset int, form byte, charLen int) {
	t := c.t
	t.putBytes(typ, flag, precision, scale)
	t.putUB(uint64(maxLen))
	t.putUB(uint64(arrayLen))
	t.putUB(contFlag)
	if toid == nil {
		t.putBytes(0)
	} else {
		t.putUB(uint64(len(toid)))
		t.putCLR(toid)
	}
	t.putUB(uint64(version))
	t.putUB(uint64(charset))
	t.putBytes(form)
	t.putUB(uint64(charLen))
	if t.ttcVersion >= 8 {
		t.putUB(0)
	}
}

func (col *Column) defineLen() int {
	switch col.Type {
	case typeCLOB, typeBLOB, typeLong, typeLongRaw:
		return 0x3fffffff
	}
	return 0x7fffffff
}

func (col *Column) defineContFlag() uint64 {
	switch col.Type {
	case typeCLOB, typeBLOB:
		return col.contFlag
	}
	return 0
}

// writeBindValues writes message 7 with the arguments' values, the LONG
// ones last.
func (c *Conn) writeBindValues(cur *cursor) {
	if len(cur.binds) == 0 {
		return
	}
	t := c.t
	t.putBytes(7)
	for _, b := range cur.binds {
		if b.typ != typeLongVarchar && b.typ != typeLongRaw {
			t.putCLR(b.value)
		}
	}
	for _, b := range cur.binds {
		if b.typ == typeLongVarchar || b.typ == typeLongRaw {
			t.putCLR(b.value)
		}
	}
}

// release queues the cursor to be closed with the next call.
func (cur *cursor) release() {
	if cur.id != 0 {
		cur.c.cursors = append(cur.c.cursors, cur.id)
		cur.id = 0
	}
	cur.more = false
}

// fetch asks for the next rows; the first fetch of a query with LOB or LONG
// columns defines them as plain values first.
func (cur *cursor) fetch() error {
	c := cur.c
	t := c.t
	t.begin()
	c.piggybackClose()
	if cur.needDefine {
		cur.needDefine = false
		for i := range cur.columns {
			col := &cur.columns[i]
			col.defineType = col.Type
			switch col.Type {
			case typeCLOB:
				col.defineType = typeLongVarchar
			case typeBLOB:
				col.defineType = typeLongRaw
			}
		}
		c.oall8(opDefine|opFetch|opNotPLSQL, c.prefetch, nil, cur, true)
	} else {
		t.putBytes(3, 5, 0)
		t.putUB(uint64(cur.id))
		t.putUB(uint64(c.prefetch))
	}
	if err := t.send(); err != nil {
		return c.broken(err)
	}
	err := c.readReply(cur.handle)
	if c.last != nil {
		if c.last.cursor != 0 {
			cur.id = c.last.cursor
		}
		cur.more = c.last.code == 0
	}
	return err
}

// handle reads the messages of a statement's reply.
func (cur *cursor) handle(msg byte) (bool, error) {
	c := cur.c
	t := c.t
	switch msg {
	case 16:
		return true, cur.readDescribe()
	case 6:
		return true, cur.readRowHeader()
	case 21:
		if _, err := t.sb(); err != nil {
			return true, err
		}
		n := (len(cur.columns) + 7) / 8
		b, err := t.take(n)
		if err != nil {
			return true, err
		}
		cur.bitvec = append([]byte(nil), b...)
		return true, nil
	case 7:
		if cur.dirs != nil && len(cur.columns) == 0 {
			return true, cur.readOutBinds()
		}
		return true, cur.readRow()
	case 8:
		return true, cur.readReturnParams()
	case 11:
		if err := cur.readRowHeader(); err != nil {
			return true, err
		}
		cur.dirs = make([]byte, len(cur.binds))
		for i := range cur.binds {
			d, err := t.byte()
			if err != nil {
				return true, err
			}
			cur.dirs[i] = d
		}
		return true, nil
	case 19:
		// The server asks to be acknowledged before it goes on.
		// Written as is: the rest of the reply may already be buffered.
		if err := t.writePacket(pktData, 0, []byte{0, 0, 19}); err != nil {
			return true, err
		}
		return true, nil
	case 27:
		return true, errors.New("oracle: implicit result sets are not supported")
	}
	return false, nil
}

func (cur *cursor) readDescribe() error {
	t := cur.c.t
	n, err := t.byte()
	if err != nil {
		return err
	}
	if _, err := t.take(int(n)); err != nil {
		return err
	}
	if _, err := t.sb(); err != nil { // the longest row
		return err
	}
	count, err := t.int()
	if err != nil {
		return err
	}
	if count < 0 || count > 1000 {
		return errMalformed
	}
	if count > 0 {
		if _, err := t.byte(); err != nil {
			return err
		}
	}
	cols := make([]Column, count)
	for i := range cols {
		if err := cur.readColumn(&cols[i]); err != nil {
			return err
		}
	}
	cur.columns = cols
	cur.prev = make([]any, count)
	if _, err := t.dlc(); err != nil {
		return err
	}
	v := t.ttcVersion
	if v >= 3 {
		if _, err := t.sb(); err != nil {
			return err
		}
		if _, err := t.sb(); err != nil {
			return err
		}
	}
	if v >= 4 {
		if _, err := t.sb(); err != nil {
			return err
		}
		if _, err := t.sb(); err != nil {
			return err
		}
	}
	if v >= 5 {
		if _, err := t.dlc(); err != nil {
			return err
		}
	}
	return nil
}

func (cur *cursor) readColumn(col *Column) error {
	c := cur.c
	t := c.t
	var err error
	b := func() int {
		if err != nil {
			return 0
		}
		var v byte
		v, err = t.byte()
		return int(v)
	}
	n := func() int64 {
		if err != nil {
			return 0
		}
		var v int64
		v, err = t.sb()
		return v
	}
	col.Type = b()
	col.flag = byte(b())
	col.Precision = b()
	switch col.Type {
	case typeNumber, typeTimestamp, typeTimestampTZ, typeIntervalDS, typeTimestampLTZ,
		typeTimestampDTY, typeTimestampTZD, typeIntervalDSD, typeTimestampLZD:
		col.Scale = int(n())
	default:
		col.Scale = b()
	}
	col.Size = int(n())
	n() // array length
	col.contFlag = uint64(n())
	if err != nil {
		return err
	}
	if col.toid, err = t.dlc(); err != nil {
		return err
	}
	col.version = int(n())
	col.charset = int(n())
	col.charsetForm = b()
	col.charLen = int(n())
	if t.ttcVersion >= 8 {
		n() // collation
	}
	col.Nullable = b() > 0
	b() // the name's length in 7-bit
	if err != nil {
		return err
	}
	name, err := t.dlc()
	if err != nil {
		return err
	}
	schema, err := t.dlc()
	if err != nil {
		return err
	}
	typeName, err := t.dlc()
	if err != nil {
		return err
	}
	if col.Name, err = decodeString(name, c.nego.charset); err != nil {
		return err
	}
	col.TypeName = string(typeName)
	if len(schema) > 0 {
		col.TypeName = string(schema) + "." + col.TypeName
	}
	if t.ttcVersion >= 3 {
		n() // position
	}
	if t.ttcVersion >= 6 {
		n() // UDS flags
	}
	if t.ttcVersion >= 17 {
		if _, err := t.dlc(); err != nil {
			return err
		}
		if _, err := t.dlc(); err != nil {
			return err
		}
	}
	if col.charset == 0 {
		switch col.charsetForm {
		case 1:
			col.charset = c.nego.charset
		case 2:
			col.charset = c.nego.ncharset
		}
	}
	if col.Type == typeNumber && col.Precision == 0 && col.Scale == 0 {
		col.Scale = 0
	}
	return err
}

// readRowHeader reads message 6, which may carry the bit vector of the
// next row.
func (cur *cursor) readRowHeader() error {
	t := cur.c.t
	if _, err := t.byte(); err != nil {
		return err
	}
	for range 4 {
		if _, err := t.sb(); err != nil {
			return err
		}
	}
	bv, err := t.dlc()
	if err != nil {
		return err
	}
	if len(bv) > 0 {
		cur.bitvec = append([]byte(nil), bv...)
	}
	_, err = t.dlc()
	return err
}

// readRow reads message 7, one row.
func (cur *cursor) readRow() error {
	t := cur.c.t
	row := make([]any, len(cur.columns))
	for i := range cur.columns {
		col := &cur.columns[i]
		if cur.bitvec != nil && i/8 < len(cur.bitvec) && cur.bitvec[i/8]&(1<<(i%8)) == 0 {
			row[i] = cur.prev[i]
			continue
		}
		v, err := cur.readValue(col)
		if err != nil {
			return err
		}
		row[i] = v
		switch col.defineType {
		case typeLongVarchar, typeLongRaw, typeLong, typeLongVarRaw:
			if _, err := t.sb(); err != nil {
				return err
			}
			if _, err := t.sb(); err != nil {
				return err
			}
		}
	}
	cur.bitvec = nil
	cur.prev = row
	cur.rows = append(cur.rows, row)
	return nil
}

// readValue reads one column value.
func (cur *cursor) readValue(col *Column) (any, error) {
	c := cur.c
	t := c.t
	switch col.Type {
	case typeROWID:
		n, err := t.byte()
		if err != nil || n == 0 {
			return nil, err
		}
		var parts [5]uint64
		for i, size := range []int{4, 2, 1, 4, 2} {
			if size == 1 {
				b, err := t.byte()
				if err != nil {
					return nil, err
				}
				parts[i] = uint64(b)
				continue
			}
			v, err := t.ub()
			if err != nil {
				return nil, err
			}
			parts[i] = v
		}
		if parts == [5]uint64{} {
			return nil, nil
		}
		return rowidString(parts[0], parts[1], parts[3], parts[4]), nil
	case typeVarchar, typeChar:
		if col.charLen == 0 && col.defineType == 0 {
			return nil, nil
		}
	case typeRaw:
		if col.Size == 0 && col.defineType == 0 {
			return nil, nil
		}
	}
	data, err := t.clr()
	if err != nil || data == nil {
		return nil, err
	}
	return decodeValue(col, data)
}

// decodeValue turns a column's bytes into its natural Go value.
func decodeValue(col *Column, data []byte) (any, error) {
	switch col.Type {
	case typeVarchar, typeChar, typeLong, typeCLOB, typeLongVarchar:
		return decodeString(data, col.charset)
	case typeRaw, typeLongRaw, typeBLOB, typeLongVarRaw:
		return data, nil
	case typeNumber, typeBinaryInt:
		s, err := decodeNumber(data)
		if err != nil {
			return nil, err
		}
		return numberValue(s), nil
	case typeBinaryDouble:
		return decodeBinaryDouble(data)
	case typeBinaryFloat:
		return decodeBinaryFloat(data)
	case typeDate, typeTimestamp, typeTimestampDTY, typeTimestampTZ, typeTimestampTZD, typeTimestampLTZ, typeTimestampLZD:
		return decodeTime(data)
	case typeIntervalDS, typeIntervalDSD:
		return decodeIntervalDS(data)
	case typeIntervalYM, typeIntervalYMD:
		return decodeIntervalYM(data)
	case typeBoolean:
		return len(data) > 0 && data[len(data)-1] != 0, nil
	case typeUROWID:
		// A universal ROWID: a physical one in its bytes, else the text.
		if len(data) > 0 && data[0] == 1 && len(data) >= 13 {
			be := func(b []byte) uint64 {
				var v uint64
				for _, x := range b {
					v = v<<8 | uint64(x)
				}
				return v
			}
			return rowidString(be(data[1:5]), be(data[5:7]), be(data[7:11]), be(data[11:13])), nil
		}
		return string(data), nil
	}
	return data, nil
}

// readReturnParams reads message 8 of a statement's reply.
func (cur *cursor) readReturnParams() error {
	t := cur.c.t
	n, err := t.int()
	if err != nil {
		return err
	}
	for range n {
		if _, err := t.sb(); err != nil {
			return err
		}
	}
	if _, err := t.sb(); err != nil {
		return err
	}
	if n, err = t.int(); err != nil {
		return err
	}
	for range n {
		if _, _, _, err := t.keyVal(); err != nil {
			return err
		}
	}
	if t.ttcVersion >= 4 {
		if n, err = t.int(); err != nil {
			return err
		}
		if n > 0 {
			if _, err := t.take(n); err != nil {
				return err
			}
		}
	}
	return nil
}

// readOutBinds reads the values of a PL/SQL block's OUT arguments.
func (cur *cursor) readOutBinds() error {
	t := cur.c.t
	for i, b := range cur.binds {
		if i >= len(cur.dirs) || cur.dirs[i] == 32 {
			continue
		}
		data, err := t.clr()
		if err != nil {
			return err
		}
		if _, err := t.sb(); err != nil {
			return err
		}
		if b.out == nil {
			continue
		}
		var v any
		if data != nil {
			col := &Column{Type: int(b.typ), charset: b.charset}
			if col.charset == 0 {
				col.charset = cur.c.nego.charset
			}
			if v, err = decodeValue(col, data); err != nil {
				return err
			}
		}
		if err := assign(b.out.Dest, v); err != nil {
			return fmt.Errorf("oracle: OUT argument %d: %w", i+1, err)
		}
	}
	return nil
}

// NamedArg is an argument given by name; arguments are bound in the order
// they are given, so the name is for reading only.
type NamedArg struct {
	Name  string
	Value any
}

// Exec runs a statement that returns no rows. Outside a transaction a DML
// statement or PL/SQL block commits as it runs.
func (c *Conn) Exec(ctx context.Context, sql string, args ...any) (Result, error) {
	var res Result
	err := c.call(ctx, func() error {
		cur, err := c.execute(sql, args)
		if err != nil {
			return err
		}
		res.RowsAffected = cur.affected
		cur.release()
		return nil
	})
	return res, err
}

// Query runs a statement that returns rows.
func (c *Conn) Query(ctx context.Context, sql string, args ...any) (*Rows, error) {
	var cur *cursor
	err := c.call(ctx, func() error {
		var err error
		cur, err = c.execute(sql, args)
		return err
	})
	if err != nil {
		return nil, err
	}
	return &Rows{cur: cur, ctx: ctx}, nil
}

// QueryRow runs a query and returns its first row.
func (c *Conn) QueryRow(ctx context.Context, sql string, args ...any) *Row {
	rows, err := c.Query(ctx, sql, args...)
	return &Row{rows: rows, err: err}
}
