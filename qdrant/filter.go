// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"fmt"

	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// Filter selects points by their payload and ids: every Must condition
// holds, at least one Should does (if there are any), and no MustNot does.
type Filter struct {
	Must    []Condition
	Should  []Condition
	MustNot []Condition
}

// Condition is one test of a Filter; make one with Match, MatchAny,
// MatchExcept, MatchText, Range, HasID, IsEmpty, IsNull or Nested, or Sub
// for a filter within a filter.
type Condition struct {
	encode func(e *pw.Encoder) error
}

func fieldCondition(key string, fill func(e *pw.Encoder) error) Condition {
	return Condition{encode: func(e *pw.Encoder) error {
		var err error
		e.Message(1, func(e *pw.Encoder) {
			e.String(1, key)
			err = fill(e)
		})
		return err
	}}
}

// Match holds where the payload field key equals value: a string (a
// keyword), an integer or a bool.
func Match(key string, value any) Condition {
	return fieldCondition(key, func(e *pw.Encoder) error {
		var err error
		e.Message(2, func(e *pw.Encoder) {
			switch v := value.(type) {
			case string:
				e.String(1, v)
			case bool:
				e.Bool(3, v)
			default:
				n, ok := asInt64(v)
				if !ok {
					err = fmt.Errorf("%w: Match on %T; use a string, an integer or a bool", ErrUnsupportedValue, value)
					return
				}
				e.Int64(2, n)
			}
		})
		return err
	})
}

// MatchAny holds where the payload field key equals any of values, all
// strings or all integers.
func MatchAny[T string | int | int64](key string, values ...T) Condition {
	return matchSet(key, 5, 6, values)
}

// MatchExcept holds where the payload field key equals none of values.
func MatchExcept[T string | int | int64](key string, values ...T) Condition {
	return matchSet(key, 8, 7, values)
}

func matchSet[T string | int | int64](key string, stringsField, intsField int, values []T) Condition {
	return fieldCondition(key, func(e *pw.Encoder) error {
		e.Message(2, func(e *pw.Encoder) {
			var zero T
			if _, ok := any(zero).(string); ok {
				e.Message(stringsField, func(e *pw.Encoder) {
					for _, v := range values {
						e.String(1, any(v).(string))
					}
				})
				return
			}
			e.Message(intsField, func(e *pw.Encoder) {
				ints := make([]uint64, len(values))
				for i, v := range values {
					n, _ := asInt64(v)
					ints[i] = uint64(n)
				}
				e.PackedUvarints(1, ints)
			})
		})
		return nil
	})
}

// MatchText holds where the text in payload field key contains text, by
// the field's full-text index.
func MatchText(key, text string) Condition {
	return fieldCondition(key, func(e *pw.Encoder) error {
		e.Message(2, func(e *pw.Encoder) { e.String(4, text) })
		return nil
	})
}

// Bounds is a range of numbers; a nil bound is open.
type Bounds struct {
	GT, GTE, LT, LTE *float64
}

// Float makes a bound.
func Float(f float64) *float64 { return &f }

// Range holds where the number in payload field key is within bounds.
func Range(key string, bounds Bounds) Condition {
	return fieldCondition(key, func(e *pw.Encoder) error {
		e.Message(3, func(e *pw.Encoder) {
			if bounds.LT != nil {
				e.Double(1, *bounds.LT)
			}
			if bounds.GT != nil {
				e.Double(2, *bounds.GT)
			}
			if bounds.GTE != nil {
				e.Double(3, *bounds.GTE)
			}
			if bounds.LTE != nil {
				e.Double(4, *bounds.LTE)
			}
		})
		return nil
	})
}

// HasID holds for the points with any of ids.
func HasID(ids ...ID) Condition {
	return Condition{encode: func(e *pw.Encoder) error {
		e.Message(3, func(e *pw.Encoder) {
			for _, id := range ids {
				id.encode(e, 1)
			}
		})
		return nil
	}}
}

// IsEmpty holds where payload field key is missing, null or an empty list.
func IsEmpty(key string) Condition {
	return Condition{encode: func(e *pw.Encoder) error {
		e.Message(2, func(e *pw.Encoder) { e.String(1, key) })
		return nil
	}}
}

// IsNull holds where payload field key is null.
func IsNull(key string) Condition {
	return Condition{encode: func(e *pw.Encoder) error {
		e.Message(5, func(e *pw.Encoder) { e.String(1, key) })
		return nil
	}}
}

// Sub holds where filter does: a filter nested as a condition, for an OR of
// ANDs and the like.
func Sub(filter Filter) Condition {
	return Condition{encode: func(e *pw.Encoder) error {
		var err error
		e.Message(4, func(e *pw.Encoder) { err = filter.encodeFields(e) })
		return err
	}}
}

// Nested holds where some element of the array of objects at payload field
// key matches filter as a whole.
func Nested(key string, filter Filter) Condition {
	return Condition{encode: func(e *pw.Encoder) error {
		var err error
		e.Message(6, func(e *pw.Encoder) {
			e.String(1, key)
			e.Message(2, func(e *pw.Encoder) { err = filter.encodeFields(e) })
		})
		return err
	}}
}

func (f *Filter) encodeFields(e *pw.Encoder) error {
	for _, group := range []struct {
		field      int
		conditions []Condition
	}{{1, f.Should}, {2, f.Must}, {3, f.MustNot}} {
		for _, c := range group.conditions {
			if c.encode == nil {
				return fmt.Errorf("qdrant: a zero Condition; make one with Match, Range or the others")
			}
			var err error
			e.Message(group.field, func(e *pw.Encoder) { err = c.encode(e) })
			if err != nil {
				return err
			}
		}
	}
	return nil
}

// encode writes the filter as message field, if there is one.
func (f *Filter) encode(e *pw.Encoder, field int) error {
	if f == nil {
		return nil
	}
	var err error
	e.Message(field, func(e *pw.Encoder) { err = f.encodeFields(e) })
	return err
}

func asInt64(v any) (int64, bool) {
	switch n := v.(type) {
	case int:
		return int64(n), true
	case int64:
		return n, true
	case int32:
		return int64(n), true
	case int16:
		return int64(n), true
	case int8:
		return int64(n), true
	case uint8:
		return int64(n), true
	case uint16:
		return int64(n), true
	case uint32:
		return int64(n), true
	}
	return 0, false
}
