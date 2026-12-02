// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "context"

// Ping checks that the server answers, with an empty batch.
func (c *Conn) Ping(ctx context.Context) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	saved := c.begin
	c.begin = ""
	defer func() { c.begin = saved }()
	if err := c.sendBatch(""); err != nil {
		return err
	}
	c.beginReply()
	_, err := c.drain()
	return err
}

// ResetSession has the server reset the session before the next request
// runs, as sp_reset_connection does: temporary tables dropped, SET options
// and the isolation level back to the login's, an open transaction rolled
// back. It costs no round trip: the reset rides on the next request.
//
// The reset unprepares every statement on the server too, so the
// connection forgets them: the next run of each prepares it again with
// sp_prepexec, which is still one round trip.
func (c *Conn) ResetSession() {
	c.reset = true
	c.begin = ""
	c.txOpen, c.aborted = false, false
	if c.cache != nil {
		c.cache.all()
	}
	c.unprep = c.unprep[:0]
}
