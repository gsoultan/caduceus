// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// kind is the representation of a fixed-width type.
type kind uint8

const (
	kindInt8 kind = iota
	kindInt16
	kindInt32
	kindInt64
	kindUInt8
	kindUInt16
	kindUInt32
	kindUInt64
	kindFloat32
	kindFloat64
	kindBool
	kindInt128
	kindInt256
	kindUInt128
	kindUInt256
	kindDecimal
	kindDate
	kindDate32
	kindDateTime
	kindDateTime64
	kindTime
	kindTime64
	kindUUID
	kindIPv4
	kindIPv6
	kindFixedString
	kindEnum8
	kindEnum16
	kindNothing
	kindBFloat16
)

// fixedKinds are the types of one name and no arguments, and their width.
var fixedKinds = map[string]struct {
	kind  kind
	width int
}{
	"Int8":                {kindInt8, 1},
	"Int16":               {kindInt16, 2},
	"Int32":               {kindInt32, 4},
	"Int64":               {kindInt64, 8},
	"UInt8":               {kindUInt8, 1},
	"UInt16":              {kindUInt16, 2},
	"UInt32":              {kindUInt32, 4},
	"UInt64":              {kindUInt64, 8},
	"Float32":             {kindFloat32, 4},
	"Float64":             {kindFloat64, 8},
	"BFloat16":            {kindBFloat16, 2},
	"Bool":                {kindBool, 1},
	"Int128":              {kindInt128, 16},
	"Int256":              {kindInt256, 32},
	"UInt128":             {kindUInt128, 16},
	"UInt256":             {kindUInt256, 32},
	"Date":                {kindDate, 2},
	"Date32":              {kindDate32, 4},
	"DateTime":            {kindDateTime, 4},
	"Time":                {kindTime, 4},
	"UUID":                {kindUUID, 16},
	"IPv4":                {kindIPv4, 4},
	"IPv6":                {kindIPv6, 16},
	"Nothing":             {kindNothing, 1},
	"IntervalNanosecond":  {kindInt64, 8},
	"IntervalMicrosecond": {kindInt64, 8},
	"IntervalMillisecond": {kindInt64, 8},
	"IntervalSecond":      {kindInt64, 8},
	"IntervalMinute":      {kindInt64, 8},
	"IntervalHour":        {kindInt64, 8},
	"IntervalDay":         {kindInt64, 8},
	"IntervalWeek":        {kindInt64, 8},
	"IntervalMonth":       {kindInt64, 8},
	"IntervalQuarter":     {kindInt64, 8},
	"IntervalYear":        {kindInt64, 8},
}
