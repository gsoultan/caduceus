// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package codec

import (
	"errors"
	"fmt"
)

var (
	// ErrNull is returned when a NULL is scanned into a variable that cannot
	// hold one. Scan into a pointer, an any, a []byte or a Scanner to
	// receive NULL.
	ErrNull = errors.New("caduceus/codec: cannot scan NULL into a non-nullable destination")

	// ErrOverflow is returned when a value does not fit the variable.
	ErrOverflow = errors.New("caduceus/codec: value out of range for destination")

	// ErrInexact is returned when a *big.Rat has no finite decimal, such as
	// 1/3, and so no exact numeric to send.
	ErrInexact = errors.New("caduceus/codec: fraction has no exact decimal")

	errInfinite = errors.New("caduceus/codec: infinite date or timestamp cannot be a time.Time")
	errMonths   = errors.New("caduceus/codec: an interval with months cannot be a time.Duration")
)

func errFormat(oid uint32, dest string) error {
	return &TypeError{OID: oid, Destination: dest}
}

func errEncode(oid uint32, value any) error {
	return fmt.Errorf("caduceus/codec: cannot encode %T as type %d", value, oid)
}

// errDuration is an interval longer than a time.Duration can hold.
var errDuration = errors.New("caduceus/codec: the interval is too long for a time.Duration, about 292 years")

var errRagged = errors.New("caduceus/codec: a multi-dimensional array must not be ragged")
