// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"maps"
)

// queryOptions are what a context carries for the queries run under it.
type queryOptions struct {
	id       string
	settings map[string]string
}

type queryOptionsKey struct{}

func optionsOf(ctx context.Context) queryOptions {
	if o, ok := ctx.Value(queryOptionsKey{}).(*queryOptions); ok {
		return *o
	}
	return queryOptions{}
}

// WithQueryID returns a context whose queries carry id as their query_id,
// which system.query_log and system.processes record, and which KILL QUERY
// WHERE query_id = '...' names.
func WithQueryID(ctx context.Context, id string) context.Context {
	o := optionsOf(ctx)
	o.id = id
	return context.WithValue(ctx, queryOptionsKey{}, &o)
}

// WithSettings returns a context whose queries carry these settings as
// well as the connection's, each named here winning over the connection's,
// such as {"max_execution_time": "10"} for one query. They are flagged as
// the connection's are: the server refuses one it does not know.
func WithSettings(ctx context.Context, settings map[string]string) context.Context {
	o := optionsOf(ctx)
	o.settings = merged(o.settings, settings)
	return context.WithValue(ctx, queryOptionsKey{}, &o)
}

// merged returns base with over's settings on top, sharing neither.
func merged(base, over map[string]string) map[string]string {
	m := maps.Clone(base)
	if m == nil {
		m = make(map[string]string, len(over))
	}
	maps.Copy(m, over)
	return m
}
