// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package sockio

import (
	"bytes"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"
)

// pair returns a wrapped client and the server end of a connection over
// network, "tcp" or "unix".
func pair(t *testing.T, network string) (net.Conn, net.Conn) {
	t.Helper()
	address := "127.0.0.1:0"
	if network == "unix" {
		address = filepath.Join(t.TempDir(), "s")
	}
	ln, err := net.Listen(network, address)
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err := net.Dial(network, ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server := <-accepted
	if server == nil {
		t.Fatal("accept failed")
	}
	wrapped := Wrap(client)
	t.Cleanup(func() { _ = wrapped.Close(); _ = server.Close() })
	return wrapped, server
}

func networks(t *testing.T, run func(t *testing.T, network string)) {
	for _, network := range []string{"tcp", "unix"} {
		t.Run(network, func(t *testing.T) { run(t, network) })
	}
}

func TestWrapKeepsOtherConnections(t *testing.T) {
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	if got := Wrap(a); got != a {
		t.Fatalf("Wrap(pipe) = %T, want the pipe itself", got)
	}
}

func TestWrapIsRawWhereSupported(t *testing.T) {
	networks(t, func(t *testing.T, network string) {
		client, _ := pair(t, network)
		_, raw := client.(*Conn)
		if raw != supported {
			t.Fatalf("Wrap returned %T, supported = %v", client, supported)
		}
		if Unwrap(client) == client && supported {
			t.Fatal("Unwrap did not reach the socket")
		}
		switch Unwrap(client).(type) {
		case *net.TCPConn, *net.UnixConn:
		default:
			t.Fatalf("Unwrap = %T", Unwrap(client))
		}
	})
}

// Bytes go both ways intact, in sizes either side of rawLimit, while the
// other end reads and writes concurrently.
func TestRoundTrip(t *testing.T) {
	networks(t, func(t *testing.T, network string) {
		client, server := pair(t, network)
		for _, size := range []int{1, 5, 4096, rawLimit, rawLimit + 1, 1 << 20} {
			sent := bytes.Repeat([]byte{byte(size)}, size)
			for i := range sent {
				sent[i] += byte(i)
			}
			var wg sync.WaitGroup
			wg.Add(1)
			go func() {
				defer wg.Done()
				// Echo what arrives, so the client's write can fill the
				// socket buffers and has to wait for room.
				buf := make([]byte, size)
				if _, err := io.ReadFull(server, buf); err != nil {
					t.Error(err)
					return
				}
				if _, err := server.Write(buf); err != nil {
					t.Error(err)
				}
			}()
			if n, err := client.Write(sent); err != nil || n != size {
				t.Fatalf("Write(%d) = %d, %v", size, n, err)
			}
			got := make([]byte, size)
			// Read in pieces no larger than rawLimit, as the driver does.
			for read := 0; read < size; {
				end := min(size, read+rawLimit)
				n, err := client.Read(got[read:end])
				if err != nil {
					t.Fatalf("Read = %v", err)
				}
				read += n
			}
			wg.Wait()
			if !bytes.Equal(got, sent) {
				t.Fatalf("size %d: echoed bytes differ", size)
			}
		}
	})
}

// A write larger than the socket's buffers, made of raw-sized pieces, waits
// for room and completes once the other end reads.
func TestWriteWaitsForRoom(t *testing.T) {
	client, server := pair(t, "tcp")
	total := 16 << 20
	done := make(chan error, 1)
	go func() {
		chunk := make([]byte, rawLimit)
		for sent := 0; sent < total; sent += len(chunk) {
			if _, err := client.Write(chunk); err != nil {
				done <- err
				return
			}
		}
		done <- nil
	}()
	time.Sleep(20 * time.Millisecond)
	n, err := io.Copy(io.Discard, io.LimitReader(server, int64(total)))
	if err != nil || n != int64(total) {
		t.Fatalf("Copy = %d, %v", n, err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
}

func TestEOF(t *testing.T) {
	networks(t, func(t *testing.T, network string) {
		client, server := pair(t, network)
		_ = server.Close()
		if n, err := client.Read(make([]byte, 16)); n != 0 || err != io.EOF {
			t.Fatalf("Read = %d, %v, want 0, EOF", n, err)
		}
	})
}

// A deadline ends a read waiting on the poller with the error net.Conn
// gives, which callers recognise as a timeout.
func TestReadDeadline(t *testing.T) {
	networks(t, func(t *testing.T, network string) {
		client, _ := pair(t, network)
		_ = client.SetReadDeadline(time.Now().Add(20 * time.Millisecond))
		_, err := client.Read(make([]byte, 16))
		var netErr net.Error
		if !errors.As(err, &netErr) || !netErr.Timeout() || !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatalf("Read = %v, want a timeout", err)
		}
		var op *net.OpError
		if !errors.As(err, &op) || op.Op != "read" {
			t.Fatalf("Read = %#v, want an OpError of read", err)
		}
		if errors.As(op.Err, new(*net.OpError)) {
			t.Fatalf("OpError wraps another: %v", err)
		}
	})
}

// A deadline already past ends a write at once.
func TestWriteDeadline(t *testing.T) {
	client, _ := pair(t, "tcp")
	_ = client.SetWriteDeadline(time.Unix(1, 0))
	_, err := client.Write([]byte("x"))
	if !errors.Is(err, os.ErrDeadlineExceeded) {
		t.Fatalf("Write = %v, want a timeout", err)
	}
}

// Close unblocks a read parked on the poller.
func TestCloseUnblocksRead(t *testing.T) {
	networks(t, func(t *testing.T, network string) {
		client, _ := pair(t, network)
		errs := make(chan error, 1)
		go func() {
			_, err := client.Read(make([]byte, 16))
			errs <- err
		}()
		time.Sleep(20 * time.Millisecond)
		_ = client.Close()
		select {
		case err := <-errs:
			if !errors.Is(err, net.ErrClosed) {
				t.Fatalf("Read = %v, want net.ErrClosed", err)
			}
		case <-time.After(5 * time.Second):
			t.Fatal("Read still blocked after Close")
		}
	})
}

// A write to a peer that has gone reports an error and not success.
func TestWriteToClosedPeer(t *testing.T) {
	client, server := pair(t, "tcp")
	_ = server.Close()
	var err error
	for range 100 {
		if _, err = client.Write(make([]byte, 1024)); err != nil {
			break
		}
		time.Sleep(time.Millisecond)
	}
	if err == nil {
		t.Fatal("writes to a closed peer kept succeeding")
	}
}

// A short read and write allocate nothing.
func TestNoAllocations(t *testing.T) {
	if !supported {
		t.Skip("no raw I/O on this platform")
	}
	client, server := pair(t, "tcp")
	msg := make([]byte, 64)
	buf := make([]byte, 64)
	allocs := testing.AllocsPerRun(200, func() {
		if _, err := client.Write(msg); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(server, buf); err != nil {
			t.Fatal(err)
		}
		if _, err := server.Write(msg); err != nil {
			t.Fatal(err)
		}
		if _, err := io.ReadFull(client, buf); err != nil {
			t.Fatal(err)
		}
	})
	// The server end is a plain net.Conn; neither side should allocate.
	if allocs != 0 {
		t.Fatalf("%v allocations per round trip, want 0", allocs)
	}
}

// BenchmarkRoundTrip is one small message each way, the shape of a query, over
// the wrapped socket and over the plain one.
func BenchmarkRoundTrip(b *testing.B) {
	for _, wrap := range []bool{false, true} {
		name := "net"
		if wrap {
			name = "sockio"
		}
		b.Run(name, func(b *testing.B) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				b.Fatal(err)
			}
			defer ln.Close()
			go func() {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				buf := make([]byte, 64)
				for {
					if _, err := io.ReadFull(c, buf); err != nil {
						return
					}
					if _, err := c.Write(buf); err != nil {
						return
					}
				}
			}()
			client, err := net.Dial("tcp", ln.Addr().String())
			if err != nil {
				b.Fatal(err)
			}
			if wrap {
				client = Wrap(client)
			}
			defer client.Close()
			buf := make([]byte, 64)
			b.ReportAllocs()
			for b.Loop() {
				if _, err := client.Write(buf); err != nil {
					b.Fatal(err)
				}
				if _, err := io.ReadFull(client, buf); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// Writers on several goroutines at once, as net.Conn allows, each get their
// message through whole: messages never interleave or get lost.
func TestConcurrentWriters(t *testing.T) {
	networks(t, func(t *testing.T, network string) {
		client, server := pair(t, network)
		const writers, each, size = 8, 200, 100
		var wg sync.WaitGroup
		for w := range writers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				msg := bytes.Repeat([]byte{byte('a' + w)}, size)
				for range each {
					if _, err := client.Write(msg); err != nil {
						t.Error(err)
						return
					}
				}
			}()
		}
		got := make([]byte, writers*each*size)
		// Writers that share state can lose bytes and leave the reader
		// waiting: fail rather than hang.
		_ = server.SetReadDeadline(time.Now().Add(10 * time.Second))
		done := make(chan error, 1)
		go func() {
			_, err := io.ReadFull(server, got)
			done <- err
		}()
		if err := <-done; err != nil {
			_ = client.Close()
			wg.Wait()
			t.Fatal(err)
		}
		wg.Wait()
		counts := map[byte]int{}
		for i := 0; i < len(got); i += size {
			msg := got[i : i+size]
			if !bytes.Equal(msg, bytes.Repeat(msg[:1], size)) {
				t.Fatalf("message at %d interleaved: %q", i, msg)
			}
			counts[msg[0]]++
		}
		for w := range writers {
			if counts[byte('a'+w)] != each {
				t.Fatalf("writer %d: %d messages, want %d", w, counts[byte('a'+w)], each)
			}
		}
	})
}
