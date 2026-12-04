// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"errors"
	"math/big"
	"strconv"
	"strings"
)

// Decimal128 is an IEEE 754-2008 128-bit decimal in the binary integer
// encoding MongoDB stores: 34 digits of coefficient and an exponent from
// -6176 to 6111, exact for money and anything else a float rounds.
type Decimal128 struct {
	H, L uint64
}

const (
	decimalBias        = 6176
	decimalMaxExponent = 6111
	decimalMinExponent = -6176
	decimalMaxDigits   = 34
)

var decimalMaxCoefficient = func() *big.Int {
	n, _ := new(big.Int).SetString(strings.Repeat("9", decimalMaxDigits), 10)
	return n
}()

// ErrDecimal is returned for text that is not a decimal Decimal128 can hold
// exactly.
var ErrDecimal = errors.New("bson: not a Decimal128")

// IsNaN reports whether d is NaN.
func (d Decimal128) IsNaN() bool { return d.H>>58&0x1F == 0x1F }

// IsInf reports whether d is an infinity, and its sign: +1 or -1.
func (d Decimal128) IsInf() (bool, int) {
	if d.H>>58&0x1F != 0x1E {
		return false, 0
	}
	if d.H>>63 == 1 {
		return true, -1
	}
	return true, 1
}

// BigInt returns d's coefficient, signed, and its exponent: d is
// coefficient × 10^exponent. It is false for NaN and the infinities.
func (d Decimal128) BigInt() (*big.Int, int, bool) {
	if d.IsNaN() {
		return nil, 0, false
	}
	if inf, _ := d.IsInf(); inf {
		return nil, 0, false
	}
	var exp int
	coefficient := new(big.Int)
	if d.H>>61&3 == 3 {
		// A coefficient past 2^113: non-canonical, read as zero.
		exp = int(d.H >> 47 & 0x3FFF)
	} else {
		exp = int(d.H >> 49 & 0x3FFF)
		coefficient.SetUint64(d.H & (1<<49 - 1))
		coefficient.Lsh(coefficient, 64)
		coefficient.Or(coefficient, new(big.Int).SetUint64(d.L))
		if coefficient.Cmp(decimalMaxCoefficient) > 0 {
			coefficient.SetUint64(0)
		}
	}
	if d.H>>63 == 1 {
		coefficient.Neg(coefficient)
	}
	return coefficient, exp - decimalBias, true
}

// NewDecimal128 returns coefficient × 10^exponent, false when that does not
// fit: more than 34 digits, or an exponent out of range that trailing zeros
// cannot make up.
func NewDecimal128(coefficient *big.Int, exponent int) (Decimal128, bool) {
	negative := coefficient.Sign() < 0
	c := new(big.Int).Abs(coefficient)
	ten := big.NewInt(10)
	// Too many digits, or too small an exponent: drop trailing zeros.
	for (c.Cmp(decimalMaxCoefficient) > 0 || exponent < decimalMinExponent) && c.Sign() != 0 {
		q, r := new(big.Int).QuoRem(c, ten, new(big.Int))
		if r.Sign() != 0 {
			return Decimal128{}, false
		}
		c = q
		exponent++
	}
	if c.Sign() == 0 {
		exponent = min(max(exponent, decimalMinExponent), decimalMaxExponent)
	}
	// Too large an exponent: add trailing zeros while they fit.
	for exponent > decimalMaxExponent {
		c.Mul(c, ten)
		if c.Cmp(decimalMaxCoefficient) > 0 {
			return Decimal128{}, false
		}
		exponent--
	}
	if exponent < decimalMinExponent {
		return Decimal128{}, false
	}
	lo := new(big.Int).And(c, new(big.Int).SetUint64(^uint64(0))).Uint64()
	hi := new(big.Int).Rsh(c, 64).Uint64()
	hi |= uint64(exponent+decimalBias) << 49
	if negative {
		hi |= 1 << 63
	}
	return Decimal128{H: hi, L: lo}, true
}

// ParseDecimal128 reads a decimal as MongoDB writes one: digits with an
// optional point and exponent, Infinity, -Infinity or NaN. A value with more
// than 34 significant digits is refused rather than rounded.
func ParseDecimal128(s string) (Decimal128, error) {
	orig := s
	negative := false
	if s != "" && (s[0] == '+' || s[0] == '-') {
		negative = s[0] == '-'
		s = s[1:]
	}
	switch strings.ToLower(s) {
	case "inf", "infinity":
		if negative {
			return Decimal128{H: 0xF8 << 56}, nil
		}
		return Decimal128{H: 0x78 << 56}, nil
	case "nan":
		return Decimal128{H: 0x7C << 56}, nil
	}
	exponent := 0
	if i := strings.IndexAny(s, "eE"); i >= 0 {
		e, err := strconv.Atoi(s[i+1:])
		if err != nil || i+1 == len(s) {
			return Decimal128{}, errDecimal(orig)
		}
		exponent = e
		s = s[:i]
	}
	if i := strings.IndexByte(s, '.'); i >= 0 {
		exponent -= len(s) - i - 1
		s = s[:i] + s[i+1:]
	}
	if s == "" || strings.Trim(s, "0123456789") != "" || exponent < -1<<20 || exponent > 1<<20 {
		return Decimal128{}, errDecimal(orig)
	}
	c, ok := new(big.Int).SetString(s, 10)
	if !ok {
		return Decimal128{}, errDecimal(orig)
	}
	if negative {
		c.Neg(c)
	}
	d, ok := NewDecimal128(c, exponent)
	if !ok {
		return Decimal128{}, errDecimal(orig)
	}
	if negative && c.Sign() == 0 {
		d.H |= 1 << 63
	}
	return d, nil
}

func errDecimal(s string) error {
	return errors.Join(ErrDecimal, errors.New("bson: cannot represent "+strconv.Quote(s)+" exactly"))
}

// String writes d as MongoDB does: plain digits for an everyday value, and
// scientific notation for a very large or very small one.
func (d Decimal128) String() string {
	if d.IsNaN() {
		return "NaN"
	}
	if inf, sign := d.IsInf(); inf {
		if sign < 0 {
			return "-Infinity"
		}
		return "Infinity"
	}
	c, exp, _ := d.BigInt()
	sign := ""
	if d.H>>63 == 1 {
		sign = "-"
	}
	digits := new(big.Int).Abs(c).String()
	adjusted := exp + len(digits) - 1
	if exp > 0 || adjusted < -6 {
		var b strings.Builder
		b.WriteString(sign)
		b.WriteByte(digits[0])
		if len(digits) > 1 {
			b.WriteByte('.')
			b.WriteString(digits[1:])
		}
		b.WriteByte('E')
		if adjusted >= 0 {
			b.WriteByte('+')
		}
		b.WriteString(strconv.Itoa(adjusted))
		return b.String()
	}
	if exp == 0 {
		return sign + digits
	}
	point := len(digits) + exp
	if point > 0 {
		return sign + digits[:point] + "." + digits[point:]
	}
	return sign + "0." + strings.Repeat("0", -point) + digits
}

// MarshalText writes d as String does.
func (d Decimal128) MarshalText() ([]byte, error) { return []byte(d.String()), nil }

// UnmarshalText reads what ParseDecimal128 reads.
func (d *Decimal128) UnmarshalText(b []byte) error {
	parsed, err := ParseDecimal128(string(b))
	if err != nil {
		return err
	}
	*d = parsed
	return nil
}
