// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"fmt"
	"slices"
	"strings"
	"testing"
)

// Every built-in PostgreSQL type a value can be written in, each at its
// edges, alone and in an array, checked against the server itself:
//
//   - read into a string, a value is exactly what the type's output function
//     prints, which format('%s', ...) gives;
//   - written back as a string parameter, it is the same value;
//   - read as its natural Go value with Values and written back as a
//     parameter, it is the same value.
//
// This is how a time of 24:00:00 read as 00:00:00, a real read with the
// digits of the double it widens to, and a json number rounded to a float64
// were found. A failure here is a value the driver changed on its way
// through.
func TestLiveEveryTypeRoundTrips(t *testing.T) {
	conn := liveConn(t, Options{})
	if _, err := conn.Exec(t.Context(), "SET TIME ZONE 'UTC'"); err != nil {
		t.Fatal(err)
	}
	types := make([]string, 0, len(typeSamples))
	for typ := range typeSamples {
		types = append(types, typ)
	}
	slices.Sort(types)
	for _, typ := range types {
		for _, literal := range typeSamples[typ] {
			for _, array := range []bool{false, true} {
				checkRoundTrip(t, conn, typ, literal, array)
			}
		}
	}
}

func checkRoundTrip(t *testing.T, conn *Conn, typ, literal string, array bool) {
	t.Helper()
	ctx := t.Context()
	cast, expr := typ, quoteLiteral(literal)+"::"+typ
	if array {
		cast, expr = typ+"[]", "ARRAY["+expr+", NULL]"
	}
	name := fmt.Sprintf("%s %q", cast, literal)

	var got, want string
	if err := conn.QueryRow(ctx, "SELECT "+expr+", format('%s', "+expr+")").Scan(&got, &want); err != nil {
		t.Errorf("%s: read: %v", name, err)
		return
	}
	// bytea read into a string is its bytes, not their text.
	if typ != "bytea" && got != want {
		t.Errorf("%s: read as a string = %q, the server prints %q", name, got, want)
	}

	same := "SELECT format('%s', $1::" + cast + ") = format('%s', " + expr + ")"
	// A json value decoded into Go maps keeps its meaning, not its spacing,
	// and an interval as a time.Duration counts a day as 24 hours, which
	// PostgreSQL's own = also does: those are compared as values.
	switch typ {
	case "json", "jsonb":
		if array {
			same = "SELECT $1::jsonb[] = (" + expr + ")::jsonb[]"
		} else {
			same = "SELECT $1::jsonb = (" + expr + ")::jsonb"
		}
	case "interval":
		same = "SELECT $1::" + cast + " = " + expr
	}
	var equal bool
	if err := conn.QueryRow(ctx, "SELECT format('%s', $1::"+cast+") = $2", want, want).Scan(&equal); err != nil || !equal {
		t.Errorf("%s: written back as a string: equal %v, %v", name, equal, err)
	}

	rows, err := conn.Query(ctx, "SELECT "+expr)
	if err != nil {
		t.Errorf("%s: query: %v", name, err)
		return
	}
	var values []any
	for rows.Next() {
		values, err = rows.Values()
	}
	rows.Close()
	if err == nil {
		err = rows.Err()
	}
	if err != nil {
		t.Errorf("%s: Values() = %v", name, err)
		return
	}
	if jsonString(typ, values[0]) {
		return // a Go string written to json is JSON text, not a JSON string
	}
	if err := conn.QueryRow(ctx, same, values[0]).Scan(&equal); err != nil || !equal {
		t.Errorf("%s: Values() gave %T %v, which written back is equal %v, %v", name, values[0], values[0], equal, err)
	}
}

// jsonString reports whether value is a JSON string scalar decoded to a Go
// string, alone or in an array, which reads as JSON text when written back.
func jsonString(typ string, value any) bool {
	if typ != "json" && typ != "jsonb" {
		return false
	}
	if list, ok := value.([]any); ok && len(list) > 0 {
		value = list[0]
	}
	_, ok := value.(string)
	return ok
}

func quoteLiteral(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }

// typeSamples are values of every built-in type a value can be written in,
// at their edges.
var typeSamples = map[string][]string{
	"bool":           {"true", "false"},
	"bytea":          {`\x`, `\x00ff10`, `\xdeadbeef`},
	"char":           {"a", " ", "\\"},
	"name":           {"abc", "Ünï"},
	"int2":           {"0", "-32768", "32767"},
	"int4":           {"0", "-2147483648", "2147483647"},
	"int8":           {"0", "-9223372036854775808", "9223372036854775807"},
	"int2vector":     {"1 2 3", ""},
	"oidvector":      {"1 2 4294967295", ""},
	"regproc":        {"now", "-"},
	"regprocedure":   {"now()", "-"},
	"regoper":        {"||/"},
	"regoperator":    {"+(integer,integer)"},
	"regclass":       {"pg_class", "-"},
	"regtype":        {"integer", "character varying"},
	"regconfig":      {"english"},
	"regdictionary":  {"simple"},
	"regnamespace":   {"pg_catalog"},
	"regrole":        {"postgres"},
	"regcollation":   {"\"C\""},
	"text":           {"", "hello", "tab\there", "ünïcødé 🐘", "back\\slash", "quote\"s", "{a,b}"},
	"varchar":        {"", "x"},
	"bpchar":         {"ab  ", ""},
	"oid":            {"0", "4294967295"},
	"tid":            {"(0,1)", "(4294967295,65535)"},
	"xid":            {"0", "4294967295"},
	"xid8":           {"0", "18446744073709551615"},
	"cid":            {"0", "4294967295"},
	"json":           {`{"a": 1, "b": [true, null]}`, `"s"`, `  {"keep":  "spaces"}  `, `1e400`},
	"jsonb":          {`{"a": 1, "b": [true, null]}`, `"ünï"`, `1.000000000000000000001`},
	"jsonpath":       {`$.a[*] ? (@ > 1)`},
	"xml":            {`<a b="1">t</a>`, `text only`},
	"point":          {"(1,2)", "(-1.5,1e-300)", "(NaN,Infinity)"},
	"lseg":           {"[(1,2),(3,4)]"},
	"path":           {"[(1,2),(3,4)]", "((1,2),(3,4),(5,6))"},
	"box":            {"(3,4),(1,2)"},
	"polygon":        {"((1,2),(3,4),(5,6))"},
	"line":           {"{1,2,3}"},
	"circle":         {"<(1,2),3>"},
	"cidr":           {"10.0.0.0/8", "2001:db8::/32", "192.168.1.5/32"},
	"inet":           {"10.0.0.1", "10.0.0.1/8", "::1", "2001:db8::1/64", "::ffff:1.2.3.4"},
	"macaddr":        {"08:00:2b:01:02:03"},
	"macaddr8":       {"08:00:2b:01:02:03:04:05"},
	"float4":         {"0", "-0", "1.5", "3.4028235e+38", "1.1754944e-38", "1e-45", "NaN", "Infinity", "-Infinity", "0.1", "16777217"},
	"float8":         {"0", "-0", "0.1", "1.7976931348623157e+308", "5e-324", "NaN", "Infinity", "-Infinity", "1.0000000000000002", "123456789012345678"},
	"money":          {"$1.50", "-$92,233,720,368,547,758.08", "$0.00"},
	"numeric":        {"0", "-0", "12.50", "1e400", "-1e-300", "NaN", "Infinity", "-Infinity", "0.000000000000000000000000000001", "123456789012345678901234567890.123456789", "1.10", "100", "1e5", "0.00"},
	"date":           {"2026-01-02", "4714-11-24 BC", "5874897-12-31", "infinity", "-infinity", "0001-01-01", "0001-12-31 BC", "2000-02-29"},
	"time":           {"00:00:00", "23:59:59.999999", "24:00:00", "12:34:56.5"},
	"timetz":         {"12:34:56+05:30", "00:00:00-15:59", "23:59:59.999999+15:59"},
	"timestamp":      {"2026-01-02 03:04:05.123456", "4714-11-24 00:00:00 BC", "294276-12-31 23:59:59.999999", "infinity", "-infinity", "2000-01-01 00:00:00", "1999-12-31 23:59:59.999999", "0001-01-01 00:00:00 BC"},
	"timestamptz":    {"2026-01-02 03:04:05.123456+00", "2026-06-02 03:04:05+05:30", "infinity", "-infinity", "1901-01-01 00:00:00+00"},
	"interval":       {"1 year 2 mons 3 days 04:05:06.789", "-1 days +02:00:00", "00:00:00", "178000000 years", "-00:00:00.000001", "1 mon -1 days"},
	"bit":            {"101", "0"},
	"varbit":         {"", "1", "10101010101"},
	"uuid":           {"a0eebc99-9c0b-4ef8-bb6d-6bb9bd380a11", "00000000-0000-0000-0000-000000000000"},
	"pg_lsn":         {"0/0", "16/B374D848", "FFFFFFFF/FFFFFFFF"},
	"tsvector":       {"'a' 'b':1A,2", ""},
	"tsquery":        {"'a' & !'b' | 'c':*"},
	"txid_snapshot":  {"10:20:10,14,15"},
	"pg_snapshot":    {"10:20:10,14,15"},
	"refcursor":      {"c1"},
	"aclitem":        {"postgres=arwdDxt/postgres"},
	"int4range":      {"[1,5)", "empty", "(,)", "[,3)", "[2,)"},
	"int8range":      {"[1,9223372036854775807)"},
	"numrange":       {"[1.5,2.25]", "(,1e400)"},
	"daterange":      {"[2026-01-01,2026-02-01)", "[-infinity,infinity]"},
	"tsrange":        {"[2026-01-01 00:00,2026-02-01 12:00)"},
	"tstzrange":      {"[2026-01-01 00:00+00,infinity)"},
	"int4multirange": {"{}", "{[1,3),[5,7)}"},
	"int8multirange": {"{[1,3)}"},
	"nummultirange":  {"{[1.5,2.5]}"},
	"datemultirange": {"{[2026-01-01,2026-02-01)}"},
	"tsmultirange":   {"{[2026-01-01 00:00,2026-02-01 00:00)}"},
	"tstzmultirange": {"{[2026-01-01 00:00+00,2026-02-01 00:00+00)}"},
}
