// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

// kind is how a column's values are read, whatever the type code that says
// so: an int and an int that may be NULL are both kindInt.
type kind uint8

const (
	kindNull kind = iota
	kindInt
	kindBit
	kindFloat
	kindMoney
	kindDecimal
	kindDateTime // datetime and smalldatetime
	kindDate
	kindTime
	kindDateTime2
	kindDateTimeOffset
	kindChar  // varchar, char, text: bytes in the collation's code page
	kindNChar // nvarchar, nchar, ntext, xml: UTF-16
	kindBinary
	kindGUID
	kindVariant
)

func kindOf(col *Column) kind {
	switch col.Type {
	case typeInt1, typeInt2, typeInt4, typeInt8, typeIntN:
		return kindInt
	case typeBit, typeBitN:
		return kindBit
	case typeFlt4, typeFlt8, typeFltN:
		return kindFloat
	case typeMoney, typeMoney4, typeMoneyN:
		return kindMoney
	case typeDecimal, typeNumeric, typeDecimalN, typeNumericN:
		return kindDecimal
	case typeDateTime, typeDateTim4, typeDateTimeN:
		return kindDateTime
	case typeDateN:
		return kindDate
	case typeTimeN:
		return kindTime
	case typeDateTime2N:
		return kindDateTime2
	case typeDateTimeOffN:
		return kindDateTimeOffset
	case typeBigVarChar, typeBigChar, typeVarChar, typeChar, typeText:
		return kindChar
	case typeNVarChar, typeNChar, typeNText, typeXML:
		return kindNChar
	case typeBigVarBinary, typeBigBinary, typeVarBinary, typeBinary, typeImage, typeUDT:
		return kindBinary
	case typeGUID:
		return kindGUID
	case typeVariant:
		return kindVariant
	}
	return kindNull
}
