// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "context"

// QueryTracer is told when each statement Exec, Query and QueryRow run starts
// and ends, on a Conn, a Tx and a Pool, for logging, metrics or tracing spans.
// Set it as Config.Tracer.
//
// The context TraceQueryStart returns is the one the statement runs in and
// TraceQueryEnd gets, so a span can be carried from one to the other. A
// query's end is when its rows are read to the end or closed, so a tracer
// sees how long the caller held them. Both run on the goroutine using the
// connection and must not use it. Without a tracer, tracing costs nothing.
type QueryTracer interface {
	TraceQueryStart(ctx context.Context, conn *Conn, data TraceQueryStartData) context.Context
	TraceQueryEnd(ctx context.Context, conn *Conn, data TraceQueryEndData)
}

// TraceQueryStartData is a statement about to run, as the caller gave it.
// Args is a copy of the caller's slice, which the tracer may keep.
type TraceQueryStartData struct {
	SQL  string
	Args []any
}

// TraceQueryEndData is how a statement ended. RowsAffected is Exec's; a
// query's is zero.
type TraceQueryEndData struct {
	RowsAffected uint64
	Err          error
}

func traceStart(sql string, args []any) TraceQueryStartData {
	var copied []any
	if len(args) > 0 {
		copied = append(make([]any, 0, len(args)), args...)
	}
	return TraceQueryStartData{SQL: sql, Args: copied}
}
