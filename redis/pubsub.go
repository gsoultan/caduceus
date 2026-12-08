// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"fmt"
	"net"
)

// Message is a message published to a channel the PubSub follows.
type Message struct {
	// Channel is where it was published; Pattern the pattern it matched,
	// for PSubscribe, and empty otherwise.
	Channel string
	Pattern string
	Payload string
}

// PubSub follows channels on a connection of its own. It is not safe for
// concurrent use, except that Close may be called from any goroutine.
type PubSub struct {
	conn *Conn
}

// Subscribe opens a connection that follows channels.
func (c *Client) Subscribe(ctx context.Context, channels ...string) (*PubSub, error) {
	return c.subscribe(ctx, "SUBSCRIBE", channels)
}

// PSubscribe opens a connection that follows the channels matching
// patterns, such as news.*.
func (c *Client) PSubscribe(ctx context.Context, patterns ...string) (*PubSub, error) {
	return c.subscribe(ctx, "PSUBSCRIBE", patterns)
}

func (c *Client) subscribe(ctx context.Context, kind string, names []string) (*PubSub, error) {
	if len(names) == 0 {
		return nil, fmt.Errorf("redis: %s needs a channel", kind)
	}
	if c.closed.Load() {
		return nil, ErrClosed
	}
	conn, err := Connect(ctx, c.config)
	if err != nil {
		return nil, err
	}
	p := &PubSub{conn: conn}
	if err := p.send(ctx, kind, names); err != nil {
		conn.Close(ctx)
		return nil, err
	}
	// A new connection hears nothing on the channels before it has
	// confirmed each of them.
	for range names {
		v, err := p.next(ctx)
		if err != nil {
			conn.Close(ctx)
			return nil, err
		}
		if e, ok := v.(*Error); ok {
			conn.Close(ctx)
			return nil, e
		}
	}
	return p, nil
}

// Subscribe follows more channels.
func (p *PubSub) Subscribe(ctx context.Context, channels ...string) error {
	return p.send(ctx, "SUBSCRIBE", channels)
}

// PSubscribe follows more patterns.
func (p *PubSub) PSubscribe(ctx context.Context, patterns ...string) error {
	return p.send(ctx, "PSUBSCRIBE", patterns)
}

// Unsubscribe stops following channels, all of them if none are named.
func (p *PubSub) Unsubscribe(ctx context.Context, channels ...string) error {
	return p.send(ctx, "UNSUBSCRIBE", channels)
}

// PUnsubscribe stops following patterns, all of them if none are named.
func (p *PubSub) PUnsubscribe(ctx context.Context, patterns ...string) error {
	return p.send(ctx, "PUNSUBSCRIBE", patterns)
}

func (p *PubSub) send(ctx context.Context, kind string, names []string) error {
	c := p.conn
	if c.broken != nil {
		return ErrClosed
	}
	c.wbuf.reset()
	c.wbuf.b = appendHeader(c.wbuf.b, '*', 1+len(names))
	c.wbuf.bulkString(kind)
	for _, n := range names {
		c.wbuf.bulkString(n)
	}
	defer c.wbuf.reset()
	if err := c.w.start(ctx, c.netConn); err != nil {
		return err
	}
	defer c.w.finish(c.netConn)
	if err := c.wbuf.writeTo(c.netConn); err != nil {
		return c.fail(err)
	}
	return nil
}

// Receive waits for the next message. Confirmations of Subscribe and the
// rest are passed over.
//
// A context that ends while no part of a message has arrived leaves the
// PubSub as it was, to call Receive again; one that ends part way through a
// message closes it, as does an error.
func (p *PubSub) Receive(ctx context.Context) (Message, error) {
	for {
		v, err := p.next(ctx)
		if err != nil {
			return Message{}, err
		}
		var items []any
		switch v := v.(type) {
		case Push:
			items = v
		case []any:
			items = v
		case *Error:
			return Message{}, v
		default:
			continue
		}
		if len(items) < 3 {
			continue
		}
		kind, _ := items[0].(string)
		switch kind {
		case "message", "smessage":
			ch, _ := items[1].(string)
			payload, _ := items[2].(string)
			return Message{Channel: ch, Payload: payload}, nil
		case "pmessage":
			if len(items) < 4 {
				continue
			}
			pat, _ := items[1].(string)
			ch, _ := items[2].(string)
			payload, _ := items[3].(string)
			return Message{Channel: ch, Pattern: pat, Payload: payload}, nil
		}
	}
}

// next reads the next reply or push.
func (p *PubSub) next(ctx context.Context) (any, error) {
	c := p.conn
	if c.broken != nil {
		return nil, ErrClosed
	}
	if err := c.w.start(ctx, c.netConn); err != nil {
		return nil, err
	}
	defer c.w.finish(c.netConn)
	if c.r.r.Buffered() == 0 {
		if _, err := c.r.r.Peek(1); err != nil {
			if ctxErr := c.w.err(); ctxErr != nil && c.r.r.Buffered() == 0 {
				// Nothing of a message was read: the connection is as
				// it was.
				return nil, ctxErr
			}
			return nil, c.fail(err)
		}
	}
	v, err := c.r.reply()
	if err != nil {
		return nil, c.fail(err)
	}
	return v, nil
}

// Close closes the connection.
func (p *PubSub) Close() error {
	err := p.conn.netConn.Close()
	if errors.Is(err, net.ErrClosed) {
		return nil
	}
	return err
}
