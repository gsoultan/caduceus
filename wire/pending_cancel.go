// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"context"
	"time"
)

// pendingCancel is the cancel a context that ended sets off under
// Config.CancelDelay: a deadline on the socket, then a CancelRequest.
type pendingCancel struct {
	finished chan struct{}
	// err is the CancelRequest's; set before finished is closed.
	err error
}

// run gives the exchange delay to read the server's answer, and asks the
// server for one. A CancelRequest that may or may not have arrived leaves
// err set, and the connection is not kept: the cancel could still land on
// a statement after this one.
func (p *pendingCancel) run(c *Conn, delay time.Duration) {
	defer close(p.finished)
	_ = c.netConn.SetDeadline(time.Now().Add(delay))
	ctx, cancel := context.WithTimeout(context.Background(), cancelTimeout)
	defer cancel()
	p.err = c.CancelRequest(ctx)
}
