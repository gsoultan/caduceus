// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"encoding/binary"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"reflect"
	"strconv"
	"time"
)

// fixedColumn is a column of a type whose every value is width bytes: the
// numbers, dates and times, UUID, IP addresses, FixedString, the enums and
// the decimals.
type fixedColumn struct {
	noPrefix
	notNull
	kind  kind
	width int
	// off is where the column's data begins in the block.
	off int
	// scale is a decimal's scale, or a DateTime64's or Time64's precision.
	scale int
	loc   *time.Location
	enum  *enumValues
}

func newFixed(c *Conn, t *typeInfo) (column, error) {
	if k, ok := fixedKinds[t.base]; ok && len(t.args) == 0 {
		col := &fixedColumn{kind: k.kind, width: k.width}
		if k.kind == kindDateTime {
			col.loc = c.location
		}
		return col, nil
	}
	col := &fixedColumn{}
	var err error
	switch t.base {
	case "DateTime":
		col.kind, col.width = kindDateTime, 4
		col.loc, err = c.zone(t.args, 0)
	case "DateTime64":
		col.kind, col.width = kindDateTime64, 8
		if col.scale, err = intArg(t, 0, 0, 9); err == nil {
			col.loc, err = c.zone(t.args, 1)
		}
	case "Time64":
		col.kind, col.width = kindTime64, 8
		col.scale, err = intArg(t, 0, 0, 9)
	case "FixedString":
		col.kind = kindFixedString
		col.width, err = intArg(t, 0, 1, 1<<20)
	case "Decimal":
		var precision int
		if precision, err = intArg(t, 0, 1, 76); err == nil {
			col.kind, col.width = kindDecimal, decimalWidth(precision)
			if len(t.args) > 1 {
				col.scale, err = intArg(t, 1, 0, precision)
			}
		}
	case "Decimal32", "Decimal64", "Decimal128", "Decimal256":
		col.kind, col.width = kindDecimal, map[string]int{"Decimal32": 4, "Decimal64": 8, "Decimal128": 16, "Decimal256": 32}[t.base]
		col.scale, err = intArg(t, 0, 0, 76)
	case "Enum8", "Enum16":
		col.kind, col.width = kindEnum8, 1
		if t.base == "Enum16" {
			col.kind, col.width = kindEnum16, 2
		}
		col.enum, err = parseEnum(t.args)
	default:
		return nil, fmt.Errorf("clickhouse: type %q is not supported", t.text)
	}
	if err != nil {
		return nil, err
	}
	return col, nil
}

func intArg(t *typeInfo, i, low, high int) (int, error) {
	if i >= len(t.args) {
		return 0, fmt.Errorf("clickhouse: type %q is malformed", t.text)
	}
	n, err := strconv.Atoi(t.args[i])
	if err != nil || n < low || n > high {
		return 0, fmt.Errorf("clickhouse: type %q is malformed", t.text)
	}
	return n, nil
}

func decimalWidth(precision int) int {
	switch {
	case precision <= 9:
		return 4
	case precision <= 18:
		return 8
	case precision <= 38:
		return 16
	}
	return 32
}

func (col *fixedColumn) read(c *Conn, rows int) error {
	n := rows * col.width
	if err := c.fill(n); err != nil {
		return err
	}
	col.off = c.r - c.pin
	c.r += n
	return nil
}

func (col *fixedColumn) at(b []byte, i int) []byte {
	from := col.off + i*col.width
	return b[from : from+col.width : from+col.width]
}

func (col *fixedColumn) signed(p []byte) int64 {
	switch col.width {
	case 1:
		return int64(int8(p[0]))
	case 2:
		return int64(int16(binary.LittleEndian.Uint16(p)))
	case 4:
		return int64(int32(binary.LittleEndian.Uint32(p)))
	}
	return int64(binary.LittleEndian.Uint64(p))
}

func (col *fixedColumn) unsigned(p []byte) uint64 {
	switch col.width {
	case 1:
		return uint64(p[0])
	case 2:
		return uint64(binary.LittleEndian.Uint16(p))
	case 4:
		return uint64(binary.LittleEndian.Uint32(p))
	}
	return binary.LittleEndian.Uint64(p)
}

func (col *fixedColumn) float(p []byte) float64 {
	switch col.kind {
	case kindFloat32:
		return float64(math.Float32frombits(binary.LittleEndian.Uint32(p)))
	case kindBFloat16:
		return float64(math.Float32frombits(uint32(binary.LittleEndian.Uint16(p)) << 16))
	}
	return math.Float64frombits(binary.LittleEndian.Uint64(p))
}

func (col *fixedColumn) time(p []byte) time.Time {
	switch col.kind {
	case kindDate:
		return time.Unix(int64(binary.LittleEndian.Uint16(p))*86400, 0).UTC()
	case kindDate32:
		return time.Unix(int64(int32(binary.LittleEndian.Uint32(p)))*86400, 0).UTC()
	case kindDateTime:
		return time.Unix(int64(binary.LittleEndian.Uint32(p)), 0).In(col.loc)
	}
	ticks := int64(binary.LittleEndian.Uint64(p))
	unit := pow10[9-col.scale]
	sec, frac := ticks/pow10[col.scale], ticks%pow10[col.scale]
	if frac < 0 {
		sec, frac = sec-1, frac+pow10[col.scale]
	}
	return time.Unix(sec, frac*unit).In(col.loc)
}

func (col *fixedColumn) duration(p []byte) time.Duration {
	if col.kind == kindTime {
		return time.Duration(int32(binary.LittleEndian.Uint32(p))) * time.Second
	}
	return time.Duration(int64(binary.LittleEndian.Uint64(p)) * pow10[9-col.scale])
}

var pow10 = [...]int64{1, 10, 100, 1e3, 1e4, 1e5, 1e6, 1e7, 1e8, 1e9}

func (col *fixedColumn) scan(b []byte, i int, dest any) (bool, error) {
	p := col.at(b, i)
	switch col.kind {
	case kindInt8, kindInt16, kindInt32, kindInt64:
		return scanInt64(col.signed(p), dest)
	case kindUInt8, kindUInt16, kindUInt32, kindUInt64:
		return scanUint64(col.unsigned(p), dest)
	case kindFloat32, kindFloat64, kindBFloat16:
		if d, ok := dest.(*float32); ok && col.kind == kindFloat32 {
			*d = math.Float32frombits(binary.LittleEndian.Uint32(p))
			return true, nil
		}
		return scanFloat64(col.float(p), dest)
	case kindBool:
		return scanBool(p[0] != 0, dest)
	case kindDate, kindDate32, kindDateTime, kindDateTime64:
		return scanTime(col.time(p), dest)
	case kindTime, kindTime64:
		if d, ok := dest.(*time.Duration); ok {
			*d = col.duration(p)
			return true, nil
		}
		return scanInt64(int64(col.duration(p)), dest)
	case kindFixedString:
		return scanBytes(p, dest)
	case kindEnum8, kindEnum16:
		if d, ok := dest.(*string); ok {
			*d = col.enum.name(col.signed(p))
			return true, nil
		}
		return scanInt64(col.signed(p), dest)
	case kindDecimal:
		return col.scanDecimal(p, dest)
	case kindUUID:
		return scanUUID(p, dest)
	case kindIPv4, kindIPv6:
		return scanAddr(col.addr(p), dest)
	case kindInt128, kindInt256, kindUInt128, kindUInt256:
		return scanBig(col.big(p), dest)
	}
	return false, nil
}

func (col *fixedColumn) scanDecimal(p []byte, dest any) (bool, error) {
	switch d := dest.(type) {
	case *string:
		*d = col.decimal(p)
		return true, nil
	case *float64:
		f, err := strconv.ParseFloat(col.decimal(p), 64)
		*d = f
		return true, err
	case *[]byte:
		*d = []byte(col.decimal(p))
		return true, nil
	}
	if col.scale == 0 && col.width <= 8 {
		return scanInt64(col.signed(p), dest)
	}
	return false, nil
}

// decimal is a decimal's text, such as "-12.50".
func (col *fixedColumn) decimal(p []byte) string {
	var digits string
	if col.width <= 8 {
		digits = strconv.FormatInt(col.signed(p), 10)
	} else {
		digits = col.big(p).String()
	}
	return placePoint(digits, col.scale)
}

// placePoint puts a decimal point scale digits from the right of digits.
func placePoint(digits string, scale int) string {
	if scale == 0 {
		return digits
	}
	sign := ""
	if digits[0] == '-' {
		sign, digits = "-", digits[1:]
	}
	for len(digits) <= scale {
		digits = "0" + digits
	}
	cut := len(digits) - scale
	return sign + digits[:cut] + "." + digits[cut:]
}

// big reads a 128 or 256 bit integer, or a decimal of that width, which is
// little-endian two's complement.
func (col *fixedColumn) big(p []byte) *big.Int {
	be := make([]byte, len(p))
	for i, x := range p {
		be[len(p)-1-i] = x
	}
	n := new(big.Int).SetBytes(be)
	if col.kind != kindUInt128 && col.kind != kindUInt256 && p[len(p)-1]&0x80 != 0 {
		n.Sub(n, new(big.Int).Lsh(big.NewInt(1), uint(8*len(p))))
	}
	return n
}

func (col *fixedColumn) addr(p []byte) netip.Addr {
	if col.kind == kindIPv4 {
		v := binary.LittleEndian.Uint32(p)
		return netip.AddrFrom4([4]byte{byte(v >> 24), byte(v >> 16), byte(v >> 8), byte(v)})
	}
	return netip.AddrFrom16([16]byte(p))
}

func (col *fixedColumn) value(b []byte, i int) any {
	p := col.at(b, i)
	switch col.kind {
	case kindInt8:
		return int8(p[0])
	case kindInt16:
		return int16(binary.LittleEndian.Uint16(p))
	case kindInt32:
		return int32(binary.LittleEndian.Uint32(p))
	case kindInt64:
		return int64(binary.LittleEndian.Uint64(p))
	case kindUInt8:
		return p[0]
	case kindUInt16:
		return binary.LittleEndian.Uint16(p)
	case kindUInt32:
		return binary.LittleEndian.Uint32(p)
	case kindUInt64:
		return binary.LittleEndian.Uint64(p)
	case kindFloat32, kindBFloat16:
		return float32(col.float(p))
	case kindFloat64:
		return col.float(p)
	case kindBool:
		return p[0] != 0
	case kindDate, kindDate32, kindDateTime, kindDateTime64:
		return col.time(p)
	case kindTime, kindTime64:
		return col.duration(p)
	case kindFixedString:
		return string(p)
	case kindEnum8, kindEnum16:
		return col.enum.name(col.signed(p))
	case kindDecimal:
		return col.decimal(p)
	case kindUUID:
		return formatUUID(uuidBytes(p))
	case kindIPv4, kindIPv6:
		return col.addr(p)
	case kindInt128, kindInt256, kindUInt128, kindUInt256:
		return col.big(p)
	}
	return nil
}

var (
	typeTime     = reflect.TypeFor[time.Time]()
	typeDuration = reflect.TypeFor[time.Duration]()
	typeBig      = reflect.TypeFor[*big.Int]()
	typeAddr     = reflect.TypeFor[netip.Addr]()
	typeString   = reflect.TypeFor[string]()
	typeAny      = reflect.TypeFor[any]()
	typeIP       = reflect.TypeFor[net.IP]()
)

func (col *fixedColumn) scanType() reflect.Type {
	switch col.kind {
	case kindInt8:
		return reflect.TypeFor[int8]()
	case kindInt16:
		return reflect.TypeFor[int16]()
	case kindInt32:
		return reflect.TypeFor[int32]()
	case kindInt64:
		return reflect.TypeFor[int64]()
	case kindUInt8:
		return reflect.TypeFor[uint8]()
	case kindUInt16:
		return reflect.TypeFor[uint16]()
	case kindUInt32:
		return reflect.TypeFor[uint32]()
	case kindUInt64:
		return reflect.TypeFor[uint64]()
	case kindFloat32, kindBFloat16:
		return reflect.TypeFor[float32]()
	case kindFloat64:
		return reflect.TypeFor[float64]()
	case kindBool:
		return reflect.TypeFor[bool]()
	case kindDate, kindDate32, kindDateTime, kindDateTime64:
		return typeTime
	case kindTime, kindTime64:
		return typeDuration
	case kindIPv4, kindIPv6:
		return typeAddr
	case kindInt128, kindInt256, kindUInt128, kindUInt256:
		return typeBig
	case kindNothing:
		return typeAny
	}
	return typeString
}
