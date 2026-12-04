// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import (
	"fmt"
	"reflect"
	"strings"
	"sync"
)

// field is one encoded field of a struct, inlined fields flattened in.
type field struct {
	name      string
	index     []int
	omitEmpty bool
	minSize   bool
	truncate  bool
}

type structInfo struct {
	fields []field
	byName map[string]int
	// inlineMap is the index of a map field tagged inline, which takes the
	// document's fields no other field names; nil when there is none.
	inlineMap []int
}

var structCache sync.Map // reflect.Type → *structInfo or error

func cachedStruct(t reflect.Type) (*structInfo, error) {
	if v, ok := structCache.Load(t); ok {
		if err, isErr := v.(error); isErr {
			return nil, err
		}
		return v.(*structInfo), nil
	}
	info := &structInfo{byName: map[string]int{}}
	err := info.add(t, nil, map[reflect.Type]bool{})
	if err != nil {
		structCache.Store(t, err)
		return nil, err
	}
	structCache.Store(t, info)
	return info, nil
}

func (s *structInfo) add(t reflect.Type, prefix []int, seen map[reflect.Type]bool) error {
	if seen[t] {
		return fmt.Errorf("bson: %s inlines itself", t)
	}
	seen[t] = true
	defer delete(seen, t)
	for i := range t.NumField() {
		sf := t.Field(i)
		if !sf.IsExported() {
			continue
		}
		tag, hasTag := sf.Tag.Lookup("bson")
		if tag == "-" {
			continue
		}
		name, opts, _ := strings.Cut(tag, ",")
		f := field{index: append(append([]int(nil), prefix...), i)}
		inline := false
		for opt := range strings.SplitSeq(opts, ",") {
			switch opt {
			case "omitempty", "omitzero":
				f.omitEmpty = true
			case "minsize":
				f.minSize = true
			case "truncate":
				f.truncate = true
			case "inline":
				inline = true
			}
		}
		if inline {
			ft := sf.Type
			if ft.Kind() == reflect.Pointer {
				return fmt.Errorf("bson: inline field %s.%s must not be a pointer", t, sf.Name)
			}
			switch ft.Kind() {
			case reflect.Struct:
				if err := s.add(ft, f.index, seen); err != nil {
					return err
				}
				continue
			case reflect.Map:
				if ft.Key().Kind() != reflect.String {
					return fmt.Errorf("bson: inline map %s.%s needs string keys", t, sf.Name)
				}
				if s.inlineMap != nil {
					return fmt.Errorf("bson: %s has two inline maps", t)
				}
				s.inlineMap = f.index
				continue
			}
			return fmt.Errorf("bson: inline field %s.%s is a %s", t, sf.Name, ft.Kind())
		}
		if !hasTag || name == "" {
			name = strings.ToLower(sf.Name)
		}
		if strings.IndexByte(name, 0) >= 0 {
			return fmt.Errorf("bson: field name %q holds a NUL", name)
		}
		if _, dup := s.byName[name]; dup {
			return fmt.Errorf("bson: %s names %q twice", t, name)
		}
		f.name = name
		s.byName[name] = len(s.fields)
		s.fields = append(s.fields, f)
	}
	return nil
}

// fieldByIndex walks to a field, allocating nil embedded pointers when alloc.
func fieldByIndex(v reflect.Value, index []int) reflect.Value {
	for _, i := range index {
		v = v.Field(i)
	}
	return v
}
