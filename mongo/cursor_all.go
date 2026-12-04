// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"reflect"

	"github.com/gsoultan/caduceus/mongo/bson"
)

func (cur *Cursor) appendAll(ctx context.Context, results any) error {
	rv := reflect.ValueOf(results)
	if rv.Kind() != reflect.Pointer || rv.Elem().Kind() != reflect.Slice {
		return errors.New("mongo: All needs a pointer to a slice")
	}
	slice := rv.Elem()
	slice.SetLen(0)
	elem := slice.Type().Elem()
	for cur.Next(ctx) {
		v := reflect.New(elem)
		if err := bson.Unmarshal(cur.Current, v.Interface()); err != nil {
			return err
		}
		slice.Set(reflect.Append(slice, v.Elem()))
	}
	return cur.Err()
}
