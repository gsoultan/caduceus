// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"math"
	"strconv"
	"time"
)

// MarshalExtJSON encodes v, a document, as MongoDB Extended JSON v2:
// canonical, which keeps every type, or relaxed, which writes numbers and
// dates as plain JSON where that loses nothing a reader needs.
func MarshalExtJSON(v any, canonical bool) ([]byte, error) {
	b, err := Marshal(v)
	if err != nil {
		return nil, err
	}
	if err := Raw(b).Validate(); err != nil {
		return nil, err
	}
	return appendExtJSONDocument(nil, Raw(b), canonical, 0), nil
}

func appendExtJSONDocument(dst []byte, r Raw, canonical bool, depth int) []byte {
	return appendExtJSONContainer(dst, r, canonical, depth, false)
}

func appendExtJSONContainer(dst []byte, r Raw, canonical bool, depth int, array bool) []byte {
	if depth > maxDepth {
		return append(dst, `"…"`...)
	}
	open, closing := byte('{'), byte('}')
	if array {
		open, closing = '[', ']'
	}
	dst = append(dst, open)
	first := true
	err := r.each(func(k string, v RawValue) error {
		if !first {
			dst = append(dst, ',')
		}
		first = false
		if !array {
			dst = strconv.AppendQuote(dst, k)
			dst = append(dst, ':')
		}
		dst = appendExtJSONValue(dst, v, canonical, depth+1)
		return nil
	})
	if err != nil {
		dst = append(dst, `"<corrupt>"`...)
	}
	return append(dst, closing)
}

func appendJSONString(dst []byte, s string) []byte {
	b, _ := json.Marshal(s)
	return append(dst, b...)
}

func appendExtJSONValue(dst []byte, v RawValue, canonical bool, depth int) []byte {
	wrap := func(key string, inner []byte) []byte {
		dst = append(dst, `{"`...)
		dst = append(dst, key...)
		dst = append(dst, `":`...)
		dst = append(dst, inner...)
		return append(dst, '}')
	}
	switch v.Type {
	case TypeDouble:
		f, _ := v.Float()
		var s string
		switch {
		case math.IsNaN(f):
			s = "NaN"
		case math.IsInf(f, 1):
			s = "Infinity"
		case math.IsInf(f, -1):
			s = "-Infinity"
		}
		if s != "" {
			return wrap("$numberDouble", strconv.AppendQuote(nil, s))
		}
		text := strconv.FormatFloat(f, 'G', -1, 64)
		if canonical {
			if f == math.Trunc(f) && math.Abs(f) < 1e15 {
				text = strconv.FormatFloat(f, 'f', 1, 64)
			}
			return wrap("$numberDouble", strconv.AppendQuote(nil, text))
		}
		if f == math.Trunc(f) && math.Abs(f) < 1e15 {
			return strconv.AppendFloat(dst, f, 'f', 1, 64)
		}
		return strconv.AppendFloat(dst, f, 'g', -1, 64)
	case TypeString:
		s, _ := v.StringValue()
		return appendJSONString(dst, s)
	case TypeDocument:
		return appendExtJSONContainer(dst, Raw(v.Data), canonical, depth, false)
	case TypeArray:
		return appendExtJSONContainer(dst, Raw(v.Data), canonical, depth, true)
	case TypeBinary:
		sub, data, _ := v.Binary()
		inner := []byte(`{"base64":"`)
		inner = base64.StdEncoding.AppendEncode(inner, data)
		inner = append(inner, `","subType":"`...)
		inner = hex.AppendEncode(inner, []byte{sub})
		inner = append(inner, `"}`...)
		return wrap("$binary", inner)
	case TypeUndefined:
		return append(dst, `{"$undefined":true}`...)
	case TypeObjectID:
		id, _ := v.ObjectID()
		return wrap("$oid", strconv.AppendQuote(nil, id.Hex()))
	case TypeBoolean:
		return strconv.AppendBool(dst, v.Data[0] != 0)
	case TypeDateTime:
		ms := int64(binary.LittleEndian.Uint64(v.Data))
		if !canonical && ms >= 0 && ms <= 253402300799999 {
			return wrap("$date", strconv.AppendQuote(nil, time.UnixMilli(ms).UTC().Format("2006-01-02T15:04:05.999Z07:00")))
		}
		return wrap("$date", wrap2("$numberLong", strconv.FormatInt(ms, 10)))
	case TypeNull:
		return append(dst, "null"...)
	case TypeRegex:
		x, _ := decodeValue(v, docAsD, depth)
		r := x.(Regex)
		inner := []byte(`{"pattern":`)
		inner = appendJSONString(inner, r.Pattern)
		inner = append(inner, `,"options":`...)
		inner = appendJSONString(inner, r.Options)
		return wrap("$regularExpression", append(inner, '}'))
	case TypeDBPointer:
		x, err := decodeValue(v, docAsD, depth)
		if err != nil {
			return append(dst, `"<corrupt>"`...)
		}
		p := x.(DBPointer)
		inner := []byte(`{"$ref":`)
		inner = appendJSONString(inner, p.DB)
		inner = append(inner, `,"$id":{"$oid":"`...)
		inner = append(inner, p.Pointer.Hex()...)
		return wrap("$dbPointer", append(inner, `"}}`...))
	case TypeJavaScript:
		s, _ := v.StringValue()
		return wrap("$code", appendJSONString(nil, s))
	case TypeSymbol:
		s, _ := v.StringValue()
		return wrap("$symbol", appendJSONString(nil, s))
	case TypeCodeWithScope:
		code, scope, ok := v.CodeWithScope()
		if !ok {
			return append(dst, `"<corrupt>"`...)
		}
		dst = append(dst, `{"$code":`...)
		dst = appendJSONString(dst, code)
		dst = append(dst, `,"$scope":`...)
		dst = appendExtJSONContainer(dst, scope, canonical, depth, false)
		return append(dst, '}')
	case TypeInt32:
		i, _ := v.Int()
		if canonical {
			return wrap("$numberInt", strconv.AppendQuote(nil, strconv.FormatInt(i, 10)))
		}
		return strconv.AppendInt(dst, i, 10)
	case TypeTimestamp:
		ts, _ := v.Timestamp()
		return wrap("$timestamp", []byte(`{"t":`+strconv.FormatUint(uint64(ts.T), 10)+`,"i":`+strconv.FormatUint(uint64(ts.I), 10)+`}`))
	case TypeInt64:
		i, _ := v.Int()
		if canonical {
			return wrap("$numberLong", strconv.AppendQuote(nil, strconv.FormatInt(i, 10)))
		}
		return strconv.AppendInt(dst, i, 10)
	case TypeDecimal128:
		dec, _ := v.Decimal128()
		return wrap("$numberDecimal", strconv.AppendQuote(nil, dec.String()))
	case TypeMinKey:
		return append(dst, `{"$minKey":1}`...)
	case TypeMaxKey:
		return append(dst, `{"$maxKey":1}`...)
	}
	return append(dst, `"<unknown>"`...)
}

func wrap2(key, quoted string) []byte {
	return []byte(`{"` + key + `":"` + quoted + `"}`)
}
