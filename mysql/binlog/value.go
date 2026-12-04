// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"encoding/binary"
	"math"
	"strings"
)

// decodeValue reads one non-NULL value of column c from the front of b and
// returns it and how many bytes it took, or n = -1 when b is too short or
// the value is not one the type allows.
func decodeValue(c *Column, b []byte) (v any, n int, err error) {
	switch c.Type {
	case TypeTiny:
		return integer(c, b, 1)
	case TypeShort:
		return integer(c, b, 2)
	case TypeInt24:
		return integer(c, b, 3)
	case TypeLong:
		return integer(c, b, 4)
	case TypeLongLong:
		return integer(c, b, 8)
	case TypeFloat:
		if len(b) < 4 {
			return nil, -1, nil
		}
		return math.Float32frombits(binary.LittleEndian.Uint32(b)), 4, nil
	case TypeDouble:
		if len(b) < 8 {
			return nil, -1, nil
		}
		return math.Float64frombits(binary.LittleEndian.Uint64(b)), 8, nil
	case TypeNewDecimal:
		return decimal(b, int(c.Meta&0xff), int(c.Meta>>8))
	case TypeYear:
		if len(b) < 1 {
			return nil, -1, nil
		}
		if b[0] == 0 {
			return int64(0), 1, nil
		}
		return int64(b[0]) + 1900, 1, nil
	case TypeDate, TypeNewDate:
		if len(b) < 3 {
			return nil, -1, nil
		}
		return formatDate(leUint(b[:3])), 3, nil
	case TypeTime:
		return oldTime(b)
	case TypeDateTime:
		return oldDateTime(b)
	case TypeTimestamp:
		if len(b) < 4 {
			return nil, -1, nil
		}
		return formatTimestamp(int64(binary.LittleEndian.Uint32(b)), 0, 0), 4, nil
	case TypeTime2:
		return time2(b, int(c.Meta))
	case TypeDateTime2:
		return datetime2(b, int(c.Meta))
	case TypeTimestamp2:
		return timestamp2(b, int(c.Meta))
	case TypeBit:
		bits := int(c.Meta&0xff) + 8*int(c.Meta>>8)
		size := (bits + 7) / 8
		if len(b) < size || size > 8 {
			return nil, -1, nil
		}
		return beUint(b[:size]), size, nil
	case TypeEnum:
		size := int(c.Meta & 0xff)
		if size < 1 || size > 2 || len(b) < size {
			return nil, -1, nil
		}
		i := leUint(b[:size])
		if c.EnumValues != nil {
			if i == 0 {
				return "", size, nil
			}
			if i <= uint64(len(c.EnumValues)) {
				return c.EnumValues[i-1], size, nil
			}
		}
		return i, size, nil
	case TypeSet:
		size := int(c.Meta & 0xff)
		if size < 1 || size > 8 || len(b) < size {
			return nil, -1, nil
		}
		bits := leUint(b[:size])
		if c.SetValues == nil {
			return bits, size, nil
		}
		var labels []string
		for i, label := range c.SetValues {
			if i < 64 && bits&(1<<i) != 0 {
				labels = append(labels, label)
			}
		}
		return strings.Join(labels, ","), size, nil
	case TypeVarchar, TypeVarString:
		prefix := 1
		if c.Meta > 255 {
			prefix = 2
		}
		return text(c, b, prefix)
	case TypeString:
		prefix := 1
		if c.Meta > 255 {
			prefix = 2
		}
		return text(c, b, prefix)
	case TypeBlob, TypeTinyBlob, TypeMediumBlob, TypeLongBlob:
		return text(c, b, int(c.Meta))
	case TypeGeometry, TypeVector:
		p, n := prefixed(b, int(c.Meta))
		if n < 0 {
			return nil, -1, nil
		}
		return append([]byte(nil), p...), n, nil
	case TypeJSON:
		p, n := prefixed(b, int(c.Meta))
		if n < 0 {
			return nil, -1, nil
		}
		s, err := jsonText(p)
		if err != nil {
			return nil, -1, err
		}
		return s, n, nil
	case TypeNull:
		return nil, 0, nil
	}
	return nil, -1, ErrUnsupported
}

func integer(c *Column, b []byte, size int) (any, int, error) {
	if len(b) < size {
		return nil, -1, nil
	}
	u := leUint(b[:size])
	if c.Unsigned {
		return u, size, nil
	}
	shift := 64 - 8*size
	return int64(u<<shift) >> shift, size, nil
}

// prefixed reads a value behind a little-endian length of size bytes.
func prefixed(b []byte, size int) ([]byte, int) {
	if size < 1 || size > 4 || len(b) < size {
		return nil, -1
	}
	n := leUint(b[:size])
	if n > uint64(len(b)-size) {
		return nil, -1
	}
	end := size + int(n)
	return b[size:end], end
}

// text reads a string column: text unless its collation is binary, which
// without metadata only CHAR and VARCHAR are assumed not to be.
func text(c *Column, b []byte, size int) (any, int, error) {
	p, n := prefixed(b, size)
	if n < 0 {
		return nil, -1, nil
	}
	if c.Collation == binaryCollation || (c.Collation == 0 && c.Type.isBlob()) {
		return append([]byte(nil), p...), n, nil
	}
	return string(p), n, nil
}

func (t ColumnType) isBlob() bool {
	switch t {
	case TypeBlob, TypeTinyBlob, TypeMediumBlob, TypeLongBlob:
		return true
	}
	return false
}
