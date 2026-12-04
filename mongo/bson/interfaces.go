// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

// Marshaler is a type that writes itself as a whole document.
type Marshaler interface {
	MarshalBSON() ([]byte, error)
}

// Unmarshaler is a type that reads itself from a whole document. The bytes
// are only valid during the call.
type Unmarshaler interface {
	UnmarshalBSON([]byte) error
}

// ValueMarshaler is a type that writes itself as one value of any type.
type ValueMarshaler interface {
	MarshalBSONValue() (Type, []byte, error)
}

// ValueUnmarshaler is a type that reads itself from one value. The bytes are
// only valid during the call.
type ValueUnmarshaler interface {
	UnmarshalBSONValue(Type, []byte) error
}
