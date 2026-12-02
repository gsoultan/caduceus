// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"runtime"
	"strings"
	"testing"
	"time"
)

// The PRELOGIN reply was read until the server marked its end, however long
// that took: before TLS, whoever answered the dial could send packets
// without end, and the client kept every byte of them.
func TestPreloginReplyIsBounded(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	go func() {
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		var header [8]byte
		if _, err := io.ReadFull(conn, header[:]); err != nil {
			return
		}
		_, _ = io.CopyN(io.Discard, conn, int64(binary.BigEndian.Uint16(header[2:]))-8)
		packet := make([]byte, 4096)
		packet[0], packet[1] = packetReply, 0 // never the end of the message
		binary.BigEndian.PutUint16(packet[2:], uint16(len(packet)))
		for range 64 << 10 { // 256 MiB
			if _, err := conn.Write(packet); err != nil {
				return
			}
		}
	}()
	config, err := ParseConfig("sqlserver://sa:x@" + listener.Addr().String() + "?encrypt=disable")
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err = ConnectConfig(ctx, config)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrMalformed) {
		t.Fatalf("ConnectConfig = %v, want ErrMalformed", err)
	}
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 16<<20 {
		t.Fatalf("kept %d MiB of a PRELOGIN reply", grown>>20)
	}
}

// A span addresses a row's bytes with 32-bit offsets. A row whose values
// added up past 2 GiB, which a MaxValueSize of a gigabyte or more allows,
// wrapped an offset negative, and slicing with it panicked. Such a row is
// now an error before any of it is read.
func TestRowPastTwoGiBIsAnError(t *testing.T) {
	c := fakeConn(nil)
	c.maxValue = 1 << 30
	c.mark, c.r, c.w = 0, math.MaxInt32-10, math.MaxInt32-10
	if _, err := c.spanOf(100); err == nil || !strings.Contains(err.Error(), "a row of more than") {
		t.Fatalf("spanOf = %v, want the row refused", err)
	}
}
