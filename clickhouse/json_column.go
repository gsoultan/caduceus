// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/json"
	"fmt"
	"reflect"
)

// jsonAsString is the serialization version of a JSON column sent as a
// String column of its text, which every query asks for with the setting
// output_format_native_write_json_as_string.
const jsonAsString = 1

// jsonColumn is a JSON column, read as its text: a version, then a String
// column.
type jsonColumn struct {
	stringColumn
}

func (col *jsonColumn) prefix(c *Conn) error {
	version, err := c.uint64()
	if err != nil {
		return err
	}
	if version != jsonAsString {
		return c.fail(fmt.Errorf("clickhouse: a JSON column in serialization %d, not as text; the server does not know output_format_native_write_json_as_string: %w", version, ErrMalformed))
	}
	return nil
}

// scan writes the JSON text into a string, []byte, json.RawMessage or
// sql.RawBytes, and decodes it into anything else, such as a map or a
// struct, with encoding/json.
func (col *jsonColumn) scan(b []byte, i int, dest any) (bool, error) {
	text := col.bytes(b, i)
	switch d := dest.(type) {
	case *string, *[]byte, *json.RawMessage:
		return scanBytes(text, dest)
	case *any:
		*d = string(text)
		return true, nil
	case json.Unmarshaler:
		return true, d.UnmarshalJSON(text)
	}
	if rv := reflect.ValueOf(dest); rv.Kind() == reflect.Pointer && !rv.IsNil() {
		switch rv.Elem().Kind() {
		case reflect.Map, reflect.Struct, reflect.Slice, reflect.Interface:
			return true, json.Unmarshal(text, dest)
		}
	}
	return scanBytes(text, dest)
}

func (col *jsonColumn) value(b []byte, i int) any { return string(col.bytes(b, i)) }

func (col *jsonColumn) scanType() reflect.Type { return reflect.TypeFor[string]() }
