// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// NamedArg is an argument for a {name:Type} parameter of the statement,
// which names the type itself.
type NamedArg struct {
	Name  string
	Value any
}

// Named returns an argument for the statement's {name:Type} parameter.
func Named(name string, value any) NamedArg { return NamedArg{Name: name, Value: value} }
