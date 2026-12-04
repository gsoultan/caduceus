// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"testing"
	"time"
)

// A statement whose context ended used to have only its socket closed, and
// SQL Server ran it on, holding its locks, until it next wrote to the client.
// The connection now sends an Attention first.
func TestCancelSendsAttention(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	c := &Conn{
		netConn:    client,
		raw:        client,
		config:     &Config{},
		in:         make([]byte, inBufferSize),
		buf:        make([]byte, inBufferSize),
		wbuf:       make([]byte, 0, 4096),
		packetSize: 4096,
		ready:      true,
	}

	packets := make(chan byte, 4)
	go func() {
		defer close(packets)
		for {
			var header [headerSize]byte
			if _, err := io.ReadFull(server, header[:]); err != nil {
				return
			}
			length := int(binary.BigEndian.Uint16(header[2:]))
			if _, err := io.CopyN(io.Discard, server, int64(length-headerSize)); err != nil {
				return
			}
			packets <- header[0]
		}
	}()

	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Millisecond)
	defer cancel()
	if _, err := c.Exec(ctx, "WAITFOR DELAY '00:01:00'"); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("Exec() = %v, want the context's deadline", err)
	}

	var got []byte
	for typ := range packets {
		got = append(got, typ)
	}
	if len(got) != 2 || got[0] != packetSQLBatch || got[1] != packetAttention {
		t.Fatalf("the server was sent packets of types %x, want a batch then an Attention", got)
	}
}
