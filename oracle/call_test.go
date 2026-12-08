// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"context"
	"io"
	"net"
	"testing"
	"time"
)

// A context cancelled as a call ends, after the call went through, must not
// leave its interrupting deadline on the socket for the next call to fail on.
func TestCallCancelledAsItEndsKeepsTheConnection(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	c := &Conn{nc: client}
	for range 50 {
		ctx, cancel := context.WithCancel(t.Context())
		err := c.call(ctx, func() error {
			cancel()
			// Let the interruption run before the call returns.
			time.Sleep(time.Millisecond)
			return nil
		})
		if err != nil {
			t.Fatal(err)
		}
		go func() { _, _ = server.Write([]byte{1}) }()
		if err := c.call(context.Background(), func() error {
			_, err := io.ReadFull(c.nc, make([]byte, 1))
			return err
		}); err != nil {
			t.Fatalf("the next call: %v", err)
		}
	}
}

// Close does not wait for a call blocked on a server that does not answer.
func TestCloseEndsABlockedCall(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	c := &Conn{nc: client}
	called := make(chan error, 1)
	started := make(chan struct{})
	go func() {
		called <- c.call(context.Background(), func() error {
			close(started)
			_, err := c.nc.Read(make([]byte, 1))
			return err
		})
	}()
	<-started
	closed := make(chan error, 1)
	go func() { closed <- c.Close(context.Background()) }()
	select {
	case <-closed:
	case <-time.After(5 * time.Second):
		t.Fatal("Close waited for the blocked call")
	}
	if err := <-called; err == nil {
		t.Error("the blocked call succeeded")
	}
}
