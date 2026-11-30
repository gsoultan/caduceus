// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "context"

// Ping checks the server answers, in one round trip.
func (c *Conn) Ping(ctx context.Context) error { return c.simple(ctx, comPing) }

// ResetSession runs COM_RESET_CONNECTION: the server rolls back any open
// transaction, drops temporary tables, user variables and prepared statements,
// and resets session variables, without the cost of logging in again. The
// connection's statement cache is emptied to match, and Config.Params are set
// again. It is what a pool runs between callers.
func (c *Conn) ResetSession(ctx context.Context) error {
	c.isolation, c.begin = "", ""
	if err := c.simple(ctx, comResetConnection); err != nil {
		return err
	}
	if c.cache != nil {
		c.cache.all()
	}
	return c.setParams(ctx)
}

// simple runs a command without arguments whose answer is an OK.
func (c *Conn) simple(ctx context.Context, cmd byte) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	if err := c.send(c.command(cmd)); err != nil {
		return err
	}
	p, err := c.readPacket()
	if err != nil {
		return err
	}
	switch firstByte(p) {
	case headerOK:
		if ok, valid := parseOK(p); valid {
			c.status = ok.status
		}
		return nil
	case headerErr:
		return parseError(p)
	}
	return c.fail(ErrMalformed)
}
