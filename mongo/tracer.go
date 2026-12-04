// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// CommandTracer is told when each command a Client sends starts and ends,
// for logging, metrics or tracing spans. Set it as Config.Tracer.
//
// The context TraceCommandStart returns is the one TraceCommandEnd gets, so
// a span can be carried from one to the other. The commands of a login, and
// the heartbeats, are not traced: they carry the password, and are not the
// program's.
type CommandTracer interface {
	TraceCommandStart(ctx context.Context, data TraceCommandStartData) context.Context
	TraceCommandEnd(ctx context.Context, data TraceCommandEndData)
}

// TraceCommandStartData is a command about to be sent. Command aliases a
// buffer reused after TraceCommandStart returns: copy it to keep it.
type TraceCommandStartData struct {
	Database    string
	CommandName string
	Command     bson.Raw
	RequestID   int32
	Address     string
}

// TraceCommandEndData is how a command ended. Reply aliases the connection's
// buffer: copy it to keep it.
type TraceCommandEndData struct {
	CommandName string
	RequestID   int32
	Duration    time.Duration
	Reply       bson.Raw
	Err         error
}
