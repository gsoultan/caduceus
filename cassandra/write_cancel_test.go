// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// A request blocked writing to a node that stopped reading ends with its
// context, though the context has no deadline; having written nothing, it
// leaves the connection, which other requests share, open.
func TestWriteBlockedOnANodeThatStoppedReadingEndsWithItsContext(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	c := &conn{
		netConn: client,
		config:  &Config{},
		waiting: map[int16]chan frame{},
		streams: make(chan int16, 1),
		done:    make(chan struct{}),
	}
	c.streams <- 0
	ctx, cancel := context.WithCancel(t.Context())
	time.AfterFunc(20*time.Millisecond, cancel)
	returned := make(chan error, 1)
	go func() {
		_, err := c.roundTrip(ctx, opOptions, nil)
		returned <- err
	}()
	select {
	case err := <-returned:
		if !errors.Is(err, context.Canceled) {
			t.Errorf("err = %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("the write never ended")
	}
	if c.closed() {
		t.Error("a request that wrote nothing closed the connection")
	}
	if len(c.streams) != 1 || len(c.waiting) != 0 {
		t.Errorf("stream not given back: %d free, %d waiting", len(c.streams), len(c.waiting))
	}
}
