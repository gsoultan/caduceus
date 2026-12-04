// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package bson reads and writes BSON, the binary documents MongoDB stores and
// speaks, with the standard library only.
//
// Marshal writes a document from a D (ordered fields), an M or any map with
// string keys, a struct, or a Raw. Unmarshal reads one into the same, or into
// an any, which gets a D. Struct fields are named by a `bson:"name"` tag, or
// otherwise by the field's name in lower case, as the MongoDB Go driver names
// them; the tag's options are omitempty, inline (a struct or map whose fields
// are the parent's) and minsize (an int64 written as int32 when it fits).
// A field tagged "-" is skipped.
//
// Each BSON type has its Go value:
//
//	double      float64           string      string
//	document    D (M in a map)    array       A
//	binary      Binary, []byte    undefined   Undefined
//	ObjectId    ObjectID          bool        bool
//	date        DateTime, time.Time  null     nil
//	regex       Regex             DBPointer   DBPointer
//	JavaScript  JavaScript        symbol      Symbol
//	code w/scope CodeWithScope    int32       int32
//	timestamp   Timestamp         int64       int64
//	decimal128  Decimal128        min / max   MinKey / MaxKey
//
// Raw is a document as it came off the wire, read in place with Lookup and
// Elements without decoding the rest of it.
package bson
