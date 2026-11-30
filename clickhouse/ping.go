// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"context"
	"fmt"
)

// Ping checks that the server answers.
func (c *Conn) Ping(ctx context.Context) error {
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	c.wbuf = appendUvarint(c.wbuf[:0], clientPing)
	if err := c.send(); err != nil {
		return err
	}
	packet, err := c.receive(&c.aside)
	if err != nil {
		return err
	}
	if packet != serverPong {
		return c.fail(fmt.Errorf("clickhouse: packet %d in place of a pong: %w", packet, ErrMalformed))
	}
	return nil
}
