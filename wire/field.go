// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import "bytes"

// Field describes one column of a result, as a RowDescription reports it.
type Field struct {
	Name                 string
	TableOID             uint32
	TableAttributeNumber uint16
	DataTypeOID          uint32
	DataTypeSize         int16
	TypeModifier         int32
	Format               int16
}

// ParseRowDescription reads a RowDescription body, appending to dst so a caller
// can reuse a slice across queries. Names are copied: the body aliases the
// connection's read buffer.
func ParseRowDescription(dst []Field, body []byte) ([]Field, error) {
	if len(body) < 2 {
		return dst, ErrProtocol
	}
	count := int(be16(body))
	body = body[2:]
	for range count {
		name, rest, ok := cutString(body)
		if !ok || len(rest) < 18 {
			return dst, ErrProtocol
		}
		dst = append(dst, Field{
			Name:                 name,
			TableOID:             be32(rest),
			TableAttributeNumber: be16(rest[4:]),
			DataTypeOID:          be32(rest[6:]),
			DataTypeSize:         int16(be16(rest[10:])),
			TypeModifier:         int32(be32(rest[12:])),
			Format:               int16(be16(rest[16:])),
		})
		body = rest[18:]
	}
	return dst, nil
}

// AppendRowTypes appends the data type OID of each field a RowDescription body
// describes, and allocates nothing when dst has room: for a caller that needs
// the types and not the names.
func AppendRowTypes(dst []uint32, body []byte) ([]uint32, error) {
	if len(body) < 2 {
		return dst, ErrProtocol
	}
	count := int(be16(body))
	body = body[2:]
	for range count {
		end := bytes.IndexByte(body, 0)
		if end < 0 || len(body)-end-1 < 18 {
			return dst, ErrProtocol
		}
		rest := body[end+1:]
		dst = append(dst, be32(rest[6:]))
		body = rest[18:]
	}
	return dst, nil
}

// SameRowDescription reports whether a RowDescription body describes exactly
// fields, their formats aside. It allocates nothing, which is what lets a
// description that is remembered be checked against the server's on every
// execution.
func SameRowDescription(fields []Field, body []byte) bool {
	if len(body) < 2 || int(be16(body)) != len(fields) {
		return false
	}
	body = body[2:]
	for i := range fields {
		field := &fields[i]
		name := len(field.Name)
		if len(body) < name+19 || body[name] != 0 || string(body[:name]) != field.Name {
			return false
		}
		rest := body[name+1:]
		if be32(rest) != field.TableOID || be16(rest[4:]) != field.TableAttributeNumber ||
			be32(rest[6:]) != field.DataTypeOID || int16(be16(rest[10:])) != field.DataTypeSize ||
			int32(be32(rest[12:])) != field.TypeModifier {
			return false
		}
		body = rest[18:]
	}
	return true
}

// ParseParameterDescription reads a ParameterDescription body into the types
// the server resolved for each parameter.
func ParseParameterDescription(dst []uint32, body []byte) ([]uint32, error) {
	if len(body) < 2 {
		return dst, ErrProtocol
	}
	count := int(be16(body))
	body = body[2:]
	if len(body) < 4*count {
		return dst, ErrProtocol
	}
	for i := range count {
		dst = append(dst, be32(body[4*i:]))
	}
	return dst, nil
}

// SplitDataRow splits a DataRow body into its values, appending to dst. A NULL
// value is a nil slice; an empty one is non-nil and zero-length. The values
// alias body.
func SplitDataRow(dst [][]byte, body []byte) ([][]byte, error) {
	if len(body) < 2 {
		return dst, ErrProtocol
	}
	count := int(be16(body))
	body = body[2:]
	for range count {
		if len(body) < 4 {
			return dst, ErrProtocol
		}
		length := int32(be32(body))
		body = body[4:]
		if length < 0 {
			dst = append(dst, nil)
			continue
		}
		if int(length) > len(body) {
			return dst, ErrProtocol
		}
		dst = append(dst, body[:length:length])
		body = body[length:]
	}
	return dst, nil
}
