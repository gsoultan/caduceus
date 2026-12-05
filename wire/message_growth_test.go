// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"bytes"
	"encoding/binary"
	"net"
	"testing"
)

func messageHeader(kind byte, length int) []byte {
	return binary.BigEndian.AppendUint32([]byte{kind}, uint32(length+4))
}

// A header claiming a message of a gigabyte used to have the buffer grown to
// a gigabyte at once, before a byte of the message had arrived.
func TestClaimedLengthAloneDoesNotGrowTheBuffer(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close() })
	conn := standIn(client, &Config{})
	go func() {
		_, _ = server.Write(append(messageHeader('D', 1<<30), make([]byte, 1000)...))
		_ = server.Close()
	}()
	if _, _, err := conn.next(); err == nil {
		t.Fatal("a message cut short was read whole")
	}
	if len(conn.rbuf) > trustedLength {
		t.Fatalf("the buffer grew to %d bytes for 1005 that arrived", len(conn.rbuf))
	}
}

// A message longer than trustedLength is still read whole as it arrives.
func TestLongMessageIsReadWhole(t *testing.T) {
	client, server := net.Pipe()
	t.Cleanup(func() { _ = client.Close(); _ = server.Close() })
	conn := standIn(client, &Config{})
	body := bytes.Repeat([]byte("0123456789abcdef"), (3*trustedLength+12345)/16)
	go func() { _, _ = server.Write(append(messageHeader('D', len(body)), body...)) }()
	kind, got, err := conn.next()
	if err != nil || kind != 'D' || !bytes.Equal(got, body) {
		t.Fatalf("next() = %q, %d bytes, %v; want the %d-byte message", kind, len(got), err, len(body))
	}
}
