// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"reflect"
)

// mapColumn is a Map column: the offsets, then every value's keys in one
// column and their values in another.
type mapColumn struct {
	notNull
	offsets
	keys, values column
}

func (col *mapColumn) prefix(c *Conn) error {
	if err := col.keys.prefix(c); err != nil {
		return err
	}
	return col.values.prefix(c)
}

func (col *mapColumn) read(c *Conn, rows int) error {
	total, err := col.offsets.read(c, rows)
	if err != nil {
		return err
	}
	if err := col.keys.read(c, total); err != nil {
		return err
	}
	return col.values.read(c, total)
}

func (col *mapColumn) scan(b []byte, i int, dest any) (bool, error) {
	rv := reflect.ValueOf(dest)
	if rv.Kind() != reflect.Pointer || rv.IsNil() || rv.Elem().Kind() != reflect.Map {
		return false, nil
	}
	from, to := col.bounds(b, i)
	m := rv.Elem()
	out := reflect.MakeMapWithSize(m.Type(), to-from)
	for j := from; j < to; j++ {
		k := reflect.New(m.Type().Key())
		if err := scanInto(col.keys, b, j, k.Interface()); err != nil {
			return true, fmt.Errorf("key %d: %w", j-from, err)
		}
		v := reflect.New(m.Type().Elem())
		if err := scanInto(col.values, b, j, v.Interface()); err != nil {
			return true, fmt.Errorf("value %d: %w", j-from, err)
		}
		out.SetMapIndex(k.Elem(), v.Elem())
	}
	m.Set(out)
	return true, nil
}

func (col *mapColumn) value(b []byte, i int) any {
	from, to := col.bounds(b, i)
	typ := col.scanType()
	out := reflect.MakeMapWithSize(typ, to-from)
	for j := from; j < to; j++ {
		k := reflect.New(typ.Key()).Elem()
		if typ.Key() != col.keys.scanType() {
			// An Array or a Tuple cannot key a Go map: its text does.
			k.SetString(fmt.Sprint(col.keys.value(b, j)))
		} else {
			setNatural(k, col.keys, b, j)
		}
		v := reflect.New(col.values.scanType()).Elem()
		setNatural(v, col.values, b, j)
		out.SetMapIndex(k, v)
	}
	return out.Interface()
}

func (col *mapColumn) scanType() reflect.Type {
	key := col.keys.scanType()
	if !key.Comparable() {
		key = typeString
	}
	return reflect.MapOf(key, col.values.scanType())
}
