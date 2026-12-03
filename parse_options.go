// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package caduceus

import (
	"fmt"
	"strconv"

	"github.com/gsoultan/caduceus/wire"
)

const (
	keyStatementCacheCapacity   = "statement_cache_capacity"
	keyDescriptionCacheCapacity = "description_cache_capacity"
	keyDefaultQueryExecMode     = "default_query_exec_mode"
)

// ParseOptions reads the connection's Options from the settings pgx read from
// a connection string, which wire.ParseConfig drops rather than send to the
// server: statement_cache_capacity, description_cache_capacity and
// default_query_exec_mode. It is what lets a string written for pgx behind a
// pooler in transaction mode keep working.
//
// As in pgx, a capacity of 0 turns that cache off, which Options spells -1.
// default_query_exec_mode=cache_statement keeps the statement cache; any
// other mode pgx knows (cache_describe, describe_exec, exec,
// simple_protocol) keeps no statement on the server, which is what each of
// them is chosen behind a pooler for. simple_protocol still binds parameters
// on the server: caduceus never interpolates them into the text. A capacity
// spelled out wins over the mode.
func ParseOptions(connString string) (Options, error) {
	settings, err := wire.Settings(connString)
	if err != nil {
		return Options{}, err
	}
	var options Options
	if err := setExecMode(&options, settings[keyDefaultQueryExecMode]); err != nil {
		return Options{}, err
	}
	for key, dst := range map[string]*int{
		keyStatementCacheCapacity:   &options.StatementCacheCapacity,
		keyDescriptionCacheCapacity: &options.DescriptionCacheCapacity,
	} {
		if v, ok := settings[key]; ok {
			if *dst, err = cacheCapacity(key, v); err != nil {
				return Options{}, err
			}
		}
	}
	return options, nil
}

// setExecMode applies pgx's default_query_exec_mode, if one is given.
func setExecMode(options *Options, mode string) error {
	switch mode {
	case "", "cache_statement":
	case "cache_describe", "describe_exec", "exec", "simple_protocol":
		options.StatementCacheCapacity = -1
	default:
		return fmt.Errorf("%w: %s %q is not one of cache_statement, cache_describe, describe_exec, exec, simple_protocol",
			wire.ErrInvalidConnString, keyDefaultQueryExecMode, mode)
	}
	return nil
}

// cacheCapacity reads a capacity as pgx did, 0 for off, and returns it as
// Options spells it, -1 for off.
func cacheCapacity(key, value string) (int, error) {
	n, err := strconv.Atoi(value)
	if err != nil || n < 0 {
		return 0, fmt.Errorf("%w: %s is not a number of statements", wire.ErrInvalidConnString, key)
	}
	if n == 0 {
		return -1, nil
	}
	return n, nil
}

// over returns o with each field it leaves at zero taken from parsed: what a
// caller sets in code wins over what the connection string says.
func (o Options) over(parsed Options) Options {
	if o.StatementCacheCapacity == 0 {
		o.StatementCacheCapacity = parsed.StatementCacheCapacity
	}
	if o.DescriptionCacheCapacity == 0 {
		o.DescriptionCacheCapacity = parsed.DescriptionCacheCapacity
	}
	return o
}
