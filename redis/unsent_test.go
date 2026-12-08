// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"context"
	"net"
	"sync"
	"testing"
	"time"
)

// TestSharedReplyBeforeSend has a server answer a command the shared
// connection has not written yet. The reply cannot be the call's: taking it
// as such would hand it a stranger's answer, and race a caller who gives up
// on the call and recycles it while the reader fills it in.
func TestSharedReplyBeforeSend(t *testing.T) {
	client, server := net.Pipe()
	defer server.Close()
	conn := &Conn{config: &Config{}, netConn: client, r: reader{r: bufio.NewReader(client)}}
	// The reader alone: with no writer, an enqueued call stays unsent.
	s := &shared{conn: conn, kick: make(chan struct{}, 1), quit: make(chan struct{}), slots: make(chan struct{}, maxInflight)}
	var wg sync.WaitGroup
	wg.Add(1)
	go func() { defer wg.Done(); s.readLoop() }()

	c := newCall(1, nil)
	if err := s.enqueue(context.Background(), c, func(b []byte) ([]byte, error) {
		return appendStrings(b, "GET", "k"), nil
	}); err != nil {
		t.Fatal(err)
	}
	go server.Write([]byte("+stranger\r\n"))

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	_, rep, err := c.wait(ctx, s)
	if err == nil {
		t.Fatalf("an unsent call was answered with %v", rep.v)
	}
	wg.Wait()
}
