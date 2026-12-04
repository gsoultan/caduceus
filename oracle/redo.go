// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf16"
)

// LogMiner reports each change as the SQL that redoes it, with the values
// as literals:
//
//	insert into "S"."T"("A","B") values ('1',TO_DATE('2026-01-02 03:04:05', 'YYYY-MM-DD HH24:MI:SS'))
//	update "S"."T" set "B" = NULL where "A" = '1' and "B" = HEXTORAW('0a0b')
//	delete from "S"."T" where "A" = '1' and "B" IS NULL
//
// When the redo predates the table's current definition LogMiner names the
// columns "COL 1", "COL 2" and gives each value as HEXTORAW of its stored
// bytes. This file reads both forms.

// redoValue is a value in redo SQL.
type redoValue struct {
	null bool
	fn   string   // upper-case function name, or "" for a bare literal
	args []string // the function's literal arguments
	text string   // a bare literal's text
}

type redoPair struct {
	col string
	val redoValue
}

// redoStmt is a parsed redo statement.
type redoStmt struct {
	op     byte // 'I', 'U', 'D'
	schema string
	table  string
	set    []redoPair // the inserted values, or an update's new values
	where  []redoPair // the old values of an update or delete
}

type redoLexer struct {
	s   string
	pos int
}

var errRedo = errors.New("oracle: cannot read LogMiner's redo SQL")

func (l *redoLexer) space() {
	for l.pos < len(l.s) && (l.s[l.pos] == ' ' || l.s[l.pos] == '\n' || l.s[l.pos] == '\t' || l.s[l.pos] == '\r') {
		l.pos++
	}
}

// next returns the next token and its kind: '"' identifier, '\” string,
// 'w' word or number, or the punctuation itself.
func (l *redoLexer) next() (byte, string, error) {
	l.space()
	if l.pos >= len(l.s) {
		return 0, "", nil
	}
	c := l.s[l.pos]
	switch c {
	case '"', '\'':
		var sb strings.Builder
		i := l.pos + 1
		for {
			j := strings.IndexByte(l.s[i:], c)
			if j < 0 {
				return 0, "", errRedo
			}
			sb.WriteString(l.s[i : i+j])
			i += j + 1
			if i < len(l.s) && l.s[i] == c {
				sb.WriteByte(c)
				i++
				continue
			}
			break
		}
		l.pos = i
		return c, sb.String(), nil
	case '(', ')', ',', '=', '.', ';':
		l.pos++
		return c, string(c), nil
	}
	start := l.pos
	for l.pos < len(l.s) {
		c := l.s[l.pos]
		if c == ' ' || c == '\n' || c == '\t' || c == '\r' || c == '(' || c == ')' || c == ',' || c == '=' || c == '"' || c == '\'' || c == ';' {
			break
		}
		l.pos++
	}
	if l.pos == start {
		return 0, "", errRedo
	}
	return 'w', l.s[start:l.pos], nil
}

func (l *redoLexer) expectWord(w string) error {
	k, t, err := l.next()
	if err != nil {
		return err
	}
	if k != 'w' || !strings.EqualFold(t, w) {
		return fmt.Errorf("%w: expected %s at %d", errRedo, w, l.pos)
	}
	return nil
}

func (l *redoLexer) expect(c byte) error {
	k, _, err := l.next()
	if err != nil {
		return err
	}
	if k != c {
		return fmt.Errorf("%w: expected %q at %d", errRedo, c, l.pos)
	}
	return nil
}

// name reads "S"."T".
func (l *redoLexer) name() (string, string, error) {
	k, a, err := l.next()
	if err != nil || k != '"' {
		return "", "", errRedo
	}
	l.space()
	if l.pos < len(l.s) && l.s[l.pos] == '.' {
		l.pos++
		k, b, err := l.next()
		if err != nil || k != '"' {
			return "", "", errRedo
		}
		return a, b, nil
	}
	return "", a, nil
}

// value reads a literal, NULL or a function of literals.
func (l *redoLexer) value() (redoValue, error) {
	k, t, err := l.next()
	if err != nil {
		return redoValue{}, err
	}
	switch k {
	case '\'':
		return redoValue{text: t}, nil
	case 'w':
		if strings.EqualFold(t, "NULL") {
			return redoValue{null: true}, nil
		}
		l.space()
		if l.pos < len(l.s) && l.s[l.pos] == '(' {
			l.pos++
			v := redoValue{fn: strings.ToUpper(t)}
			for {
				l.space()
				if l.pos < len(l.s) && l.s[l.pos] == ')' {
					l.pos++
					return v, nil
				}
				a, err := l.value()
				if err != nil {
					return v, err
				}
				if a.fn != "" {
					return v, fmt.Errorf("%w: nested function %s", errRedo, a.fn)
				}
				v.args = append(v.args, a.text)
				k, _, err := l.next()
				if err != nil {
					return v, err
				}
				if k == ')' {
					return v, nil
				}
				if k != ',' {
					return v, errRedo
				}
			}
		}
		return redoValue{text: t}, nil
	}
	return redoValue{}, fmt.Errorf("%w: unexpected %q at %d", errRedo, t, l.pos)
}

// conditions reads "C" = v and "D" IS NULL and ...
func (l *redoLexer) conditions() ([]redoPair, error) {
	var out []redoPair
	for {
		k, col, err := l.next()
		if err != nil {
			return nil, err
		}
		if k == 0 || k == ';' {
			return out, nil
		}
		if k != '"' {
			if k == 'w' && strings.EqualFold(col, "ROWID") {
				// A ROWID condition: skip it.
				if err := l.expect('='); err != nil {
					return nil, err
				}
				if _, err := l.value(); err != nil {
					return nil, err
				}
				goto and
			}
			return nil, fmt.Errorf("%w: expected a column at %d", errRedo, l.pos)
		}
		{
			k, t, err := l.next()
			if err != nil {
				return nil, err
			}
			switch {
			case k == '=':
				v, err := l.value()
				if err != nil {
					return nil, err
				}
				out = append(out, redoPair{col, v})
			case k == 'w' && strings.EqualFold(t, "IS"):
				if err := l.expectWord("NULL"); err != nil {
					return nil, err
				}
				out = append(out, redoPair{col, redoValue{null: true}})
			default:
				return nil, fmt.Errorf("%w: unexpected %q at %d", errRedo, t, l.pos)
			}
		}
	and:
		k, t, err := l.next()
		if err != nil {
			return nil, err
		}
		if k == 0 || k == ';' {
			return out, nil
		}
		if k != 'w' || !strings.EqualFold(t, "and") {
			return nil, fmt.Errorf("%w: expected and at %d", errRedo, l.pos)
		}
	}
}

// parseRedo parses an insert, update or delete as LogMiner writes it.
func parseRedo(sql string) (*redoStmt, error) {
	l := &redoLexer{s: sql}
	k, verb, err := l.next()
	if err != nil {
		return nil, err
	}
	if k != 'w' {
		return nil, errRedo
	}
	st := &redoStmt{}
	switch strings.ToLower(verb) {
	case "insert":
		st.op = 'I'
		if err := l.expectWord("into"); err != nil {
			return nil, err
		}
		if st.schema, st.table, err = l.name(); err != nil {
			return nil, err
		}
		if err := l.expect('('); err != nil {
			return nil, err
		}
		var cols []string
		for {
			k, c, err := l.next()
			if err != nil {
				return nil, err
			}
			if k != '"' {
				return nil, errRedo
			}
			cols = append(cols, c)
			if k, _, err = l.next(); err != nil {
				return nil, err
			}
			if k == ')' {
				break
			}
			if k != ',' {
				return nil, errRedo
			}
		}
		if err := l.expectWord("values"); err != nil {
			return nil, err
		}
		if err := l.expect('('); err != nil {
			return nil, err
		}
		for i := range cols {
			v, err := l.value()
			if err != nil {
				return nil, err
			}
			st.set = append(st.set, redoPair{cols[i], v})
			k, _, err := l.next()
			if err != nil {
				return nil, err
			}
			want := byte(',')
			if i == len(cols)-1 {
				want = ')'
			}
			if k != want {
				return nil, errRedo
			}
		}
	case "update":
		st.op = 'U'
		if st.schema, st.table, err = l.name(); err != nil {
			return nil, err
		}
		if err := l.expectWord("set"); err != nil {
			return nil, err
		}
		for {
			k, c, err := l.next()
			if err != nil {
				return nil, err
			}
			if k != '"' {
				return nil, errRedo
			}
			if err := l.expect('='); err != nil {
				return nil, err
			}
			v, err := l.value()
			if err != nil {
				return nil, err
			}
			st.set = append(st.set, redoPair{c, v})
			k, t, err := l.next()
			if err != nil {
				return nil, err
			}
			if k == ',' {
				continue
			}
			if k == 0 || k == ';' {
				return st, nil
			}
			if k == 'w' && strings.EqualFold(t, "where") {
				break
			}
			return nil, errRedo
		}
		if st.where, err = l.conditions(); err != nil {
			return nil, err
		}
	case "delete":
		st.op = 'D'
		if err := l.expectWord("from"); err != nil {
			return nil, err
		}
		if st.schema, st.table, err = l.name(); err != nil {
			return nil, err
		}
		k, t, err := l.next()
		if err != nil {
			return nil, err
		}
		if k == 'w' && strings.EqualFold(t, "where") {
			if st.where, err = l.conditions(); err != nil {
				return nil, err
			}
		}
	default:
		return nil, fmt.Errorf("%w: %s", errRedo, verb)
	}
	return st, nil
}

// columnMeta is what the source knows of a table's column.
type columnMeta struct {
	name      string
	dataType  string // as ALL_TAB_COLS has it: NUMBER, VARCHAR2, TIMESTAMP(6) WITH TIME ZONE
	segmentID int    // the "COL n" number
	charsetNC bool   // NCHAR, NVARCHAR2, NCLOB
}

// typeCode maps a column's type name to the type code its stored bytes
// decode as.
func (m *columnMeta) typeCode() int {
	t := m.dataType
	switch {
	case t == "NUMBER", t == "FLOAT", t == "INTEGER":
		return typeNumber
	case t == "VARCHAR2", t == "NVARCHAR2", t == "VARCHAR":
		return typeVarchar
	case t == "CHAR", t == "NCHAR":
		return typeChar
	case t == "DATE":
		return typeDate
	case t == "RAW":
		return typeRaw
	case t == "BINARY_FLOAT":
		return typeBinaryFloat
	case t == "BINARY_DOUBLE":
		return typeBinaryDouble
	case t == "CLOB", t == "NCLOB":
		return typeCLOB
	case t == "BLOB":
		return typeBLOB
	case t == "LONG":
		return typeLong
	case t == "LONG RAW":
		return typeLongRaw
	case t == "BOOLEAN":
		return typeBoolean
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "WITH LOCAL TIME ZONE"):
		return typeTimestampLTZ
	case strings.HasPrefix(t, "TIMESTAMP") && strings.HasSuffix(t, "WITH TIME ZONE"):
		return typeTimestampTZ
	case strings.HasPrefix(t, "TIMESTAMP"):
		return typeTimestamp
	case strings.HasPrefix(t, "INTERVAL DAY"):
		return typeIntervalDS
	case strings.HasPrefix(t, "INTERVAL YEAR"):
		return typeIntervalYM
	case t == "ROWID", t == "UROWID":
		return typeUROWID
	}
	return 0
}

// errSkip marks a value the source leaves out of the row: a LOB that
// LogMiner did not give.
var errSkip = errors.New("skip")

// redoTime layouts for the session's NLS formats.
const (
	nlsDate        = "YYYY-MM-DD HH24:MI:SS"
	nlsTimestamp   = "YYYY-MM-DD HH24:MI:SS.FF9"
	nlsTimestampTZ = "YYYY-MM-DD HH24:MI:SS.FF9 TZH:TZM"
	goDate         = "2006-01-02 15:04:05"
	goTimestampTZ  = "2006-01-02 15:04:05.999999999 -07:00"
)

// convertRedo turns a redo value into the column's Go value, as the driver
// returns the type from a query.
func convertRedo(m *columnMeta, v redoValue, charset, ncharset int) (any, error) {
	if v.null {
		return nil, nil
	}
	code := 0
	if m != nil {
		code = m.typeCode()
	}
	arg := func() (string, error) {
		if len(v.args) == 0 {
			return "", fmt.Errorf("%w: %s without an argument", errRedo, v.fn)
		}
		return v.args[0], nil
	}
	switch v.fn {
	case "":
		return convertText(code, v.text)
	case "HEXTORAW":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		b, err := hex.DecodeString(s)
		if err != nil {
			return nil, fmt.Errorf("%w: %v", errRedo, err)
		}
		switch code {
		case 0, typeRaw, typeLongRaw:
			return b, nil
		case typeCLOB, typeBLOB:
			return nil, errSkip // a LOB locator
		}
		cs := charset
		if m.charsetNC {
			cs = ncharset
		}
		return decodeValue(&Column{Type: code, charset: cs}, b)
	case "TO_DATE":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		return time.Parse(goDate, s)
	case "TO_TIMESTAMP":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		return time.Parse("2006-01-02 15:04:05.999999999", s)
	case "TO_TIMESTAMP_TZ":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		t, err := time.Parse(goTimestampTZ, s)
		if err != nil {
			return nil, err
		}
		if code == typeTimestampLTZ {
			return t.UTC(), nil
		}
		if _, off := t.Zone(); off == 0 {
			t = t.UTC()
		}
		return t, nil
	case "UNISTR":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		return unistr(s)
	case "EMPTY_CLOB", "EMPTY_BLOB":
		return nil, errSkip
	case "TO_DSINTERVAL":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		return parseDSInterval(s)
	case "TO_YMINTERVAL":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		return parseYMInterval(s)
	case "TO_BINARY_DOUBLE", "TO_BINARY_FLOAT", "TO_NUMBER":
		s, err := arg()
		if err != nil {
			return nil, err
		}
		return convertText(code, s)
	}
	return nil, fmt.Errorf("%w: function %s", errRedo, v.fn)
}

// convertText turns a quoted literal into the column's type.
func convertText(code int, s string) (any, error) {
	switch code {
	case typeNumber:
		if n, err := encodeNumber(s); err == nil {
			// Normalize through NUMBER's own form.
			if d, err := decodeNumber(n); err == nil {
				return numberValue(d), nil
			}
		}
		return Number(s), nil
	case typeBinaryDouble:
		return strconv.ParseFloat(s, 64)
	case typeBinaryFloat:
		f, err := strconv.ParseFloat(s, 32)
		return float32(f), err
	case typeRaw, typeLongRaw, typeBLOB:
		return hex.DecodeString(s)
	case typeBoolean:
		switch strings.ToUpper(s) {
		case "1", "TRUE", "T", "Y", "YES":
			return true, nil
		}
		return false, nil
	case typeDate:
		if t, err := time.Parse(goDate, s); err == nil {
			return t, nil
		}
	case typeTimestamp:
		if t, err := time.Parse("2006-01-02 15:04:05.999999999", s); err == nil {
			return t, nil
		}
	}
	return s, nil
}

// unistr decodes UNISTR's \XXXX escapes of UTF-16 code units.
func unistr(s string) (string, error) {
	var units []uint16
	for i := 0; i < len(s); {
		if s[i] == '\\' {
			if i+1 < len(s) && s[i+1] == '\\' {
				units = append(units, '\\')
				i += 2
				continue
			}
			if i+5 > len(s) {
				return "", errRedo
			}
			v, err := strconv.ParseUint(s[i+1:i+5], 16, 16)
			if err != nil {
				return "", errRedo
			}
			units = append(units, uint16(v))
			i += 5
			continue
		}
		r := []rune(s[i:])[0]
		units = append(units, utf16.Encode([]rune{r})...)
		i += len(string(r))
	}
	return string(utf16.Decode(units)), nil
}

// parseDSInterval reads +DDDDDDDDD HH:MI:SS.FFFFFFFFF.
func parseDSInterval(s string) (time.Duration, error) {
	s = strings.TrimSpace(s)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimLeft(s, "+-")
	var days, h, m int64
	var sec float64
	parts := strings.SplitN(s, " ", 2)
	if len(parts) != 2 {
		return 0, errRedo
	}
	days, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil {
		return 0, errRedo
	}
	hms := strings.Split(parts[1], ":")
	if len(hms) != 3 {
		return 0, errRedo
	}
	if h, err = strconv.ParseInt(hms[0], 10, 64); err != nil {
		return 0, errRedo
	}
	if m, err = strconv.ParseInt(hms[1], 10, 64); err != nil {
		return 0, errRedo
	}
	if sec, err = strconv.ParseFloat(hms[2], 64); err != nil {
		return 0, errRedo
	}
	d := time.Duration(days)*24*time.Hour + time.Duration(h)*time.Hour + time.Duration(m)*time.Minute +
		time.Duration(sec*float64(time.Second)+0.5)
	if neg {
		d = -d
	}
	return d, nil
}

// parseYMInterval reads +YY-MM.
func parseYMInterval(s string) (IntervalYM, error) {
	s = strings.TrimSpace(s)
	neg := strings.HasPrefix(s, "-")
	s = strings.TrimLeft(s, "+-")
	y, mo, ok := strings.Cut(s, "-")
	if !ok {
		return IntervalYM{}, errRedo
	}
	yy, err1 := strconv.Atoi(y)
	mm, err2 := strconv.Atoi(mo)
	if err1 != nil || err2 != nil {
		return IntervalYM{}, errRedo
	}
	if neg {
		yy, mm = -yy, -mm
	}
	return IntervalYM{yy, mm}, nil
}
