// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"context"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// fakeServer accepts one connection, answers the handshake with version,
// and then writes reply, whatever the driver sends, and then holds the
// connection open until the test ends.
func fakeServer(t *testing.T, version []byte, reply []byte) string {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	t.Cleanup(func() { close(done); _ = ln.Close() })
	go func() {
		conn, err := ln.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		buf := make([]byte, 20)
		if _, err := io.ReadFull(conn, buf); err != nil {
			return
		}
		_, _ = conn.Write(version)
		_, _ = conn.Write(reply)
		go func() { _, _ = io.Copy(io.Discard, conn) }()
		<-done
	}()
	return ln.Addr().String()
}

func success(meta ...byte) []byte {
	body := append([]byte{0xB1, msgSuccess}, meta...)
	return append(append([]byte{0, byte(len(body))}, body...), 0, 0)
}

func TestHostileServers(t *testing.T) {
	v54 := []byte{0, 0, 4, 5}
	cases := map[string]struct {
		version, reply []byte
		want           error
	}{
		"no version":        {[]byte{0, 0, 0, 0}, nil, ErrNoVersion},
		"unoffered version": {[]byte{0, 0, 9, 9}, nil, ErrProtocol},
		"garbage":           {v54, []byte{0, 3, 0xFF, 0xFF, 0xFF, 0, 0}, ErrMalformed},
		"a record at login": {v54, []byte{0, 3, 0xB1, msgRecord, 0x90, 0, 0}, ErrProtocol},
		"unknown message":   {v54, []byte{0, 3, 0xB1, 0x55, 0xA0, 0, 0}, ErrProtocol},
		"non-map metadata":  {v54, success(0x01), ErrProtocol},
		"silence":           {v54, nil, context.DeadlineExceeded},
		"half a chunk":      {v54, []byte{0, 50, 0xB1}, context.DeadlineExceeded},
	}
	for name, tc := range cases {
		t.Run(name, func(t *testing.T) {
			addr := fakeServer(t, tc.version, tc.reply)
			ctx, cancel := context.WithTimeout(t.Context(), 300*time.Millisecond)
			defer cancel()
			start := time.Now()
			c, err := ConnectConfig(ctx, &Config{Address: addr})
			if err == nil {
				c.Close(ctx)
				t.Fatal("connected")
			}
			if !errors.Is(err, tc.want) {
				t.Errorf("= %v, want %v", err, tc.want)
			}
			if time.Since(start) > 2*time.Second {
				t.Errorf("took %v", time.Since(start))
			}
		})
	}
}

// A server that answers a query with a record too big to hold is cut off.
func TestOversizedMessage(t *testing.T) {
	reply := append(success(0xA0), success(0xA0)...)
	addr := fakeServer(t, []byte{0, 0, 4, 5}, reply)
	c, err := ConnectConfig(t.Context(), &Config{Address: addr})
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close(t.Context())
	// Feed an endless run of full chunks behind the login replies.
	c.br.Reset(io.MultiReader(endless{}))
	_, err = c.Run(t.Context(), "RETURN 1", nil)
	if !errors.Is(err, ErrProtocol) || !c.IsClosed() {
		t.Fatalf("an endless message = %v, closed %v", err, c.IsClosed())
	}
}

type endless struct{}

func (endless) Read(p []byte) (int, error) {
	for i := range p {
		p[i] = 0xFF
	}
	return len(p), nil
}
