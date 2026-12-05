// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package grpcx

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"runtime"
	"strings"
	"testing"
	"testing/iotest"
	"time"
)

func frame(msg []byte) []byte {
	out := make([]byte, 5+len(msg))
	binary.BigEndian.PutUint32(out[1:], uint32(len(msg)))
	copy(out[5:], msg)
	return out
}

func server(t *testing.T, handler http.HandlerFunc) *Client {
	t.Helper()
	s := httptest.NewUnstartedServer(handler)
	s.EnableHTTP2 = true
	s.StartTLS()
	t.Cleanup(s.Close)
	c := New(Config{Address: strings.TrimPrefix(s.URL, "https://"), TLS: &tls.Config{RootCAs: s.Client().Transport.(*http.Transport).TLSClientConfig.RootCAs}, MaxRecvSize: 100})
	t.Cleanup(c.Close)
	return c
}

func TestInvoke(t *testing.T) {
	c := server(t, func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		w.Header().Set("Content-Type", "application/grpc")
		w.Header().Set("Trailer", "Grpc-Status, Grpc-Message")
		switch r.URL.Path {
		case "/echo":
			if r.Header.Get("Grpc-Timeout") == "" || r.ProtoMajor != 2 {
				w.Header().Set("Grpc-Status", "3")
				return
			}
			w.Write(body)
			w.Header().Set("Grpc-Status", "0")
		case "/fail":
			w.Write(frame(nil))
			w.Header().Set("Grpc-Status", "5")
			w.Header().Set("Grpc-Message", "no%20such%20thing")
		case "/trailers-only":
			w.Header().Set("Grpc-Status", "16")
			w.WriteHeader(200)
		case "/big":
			w.Write(frame(make([]byte, 200)))
			w.Header().Set("Grpc-Status", "0")
		case "/nostatus":
			w.Write(frame([]byte{1}))
		case "/http500":
			w.WriteHeader(503)
		case "/slow":
			<-r.Context().Done()
		}
	})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := c.Invoke(ctx, "/echo", []byte("hi"))
	if err != nil || string(got) != "hi" {
		t.Fatalf("echo = %q, %v", got, err)
	}
	var s *Status
	if _, err := c.Invoke(ctx, "/fail", nil); !errors.As(err, &s) || s.Code != NotFound || s.Message != "no such thing" {
		t.Errorf("fail = %v", err)
	}
	if _, err := c.Invoke(ctx, "/trailers-only", nil); !errors.As(err, &s) || s.Code != Unauthenticated {
		t.Errorf("trailers-only = %v", err)
	}
	if _, err := c.Invoke(ctx, "/big", nil); !errors.Is(err, ErrMessageTooLarge) {
		t.Errorf("big = %v", err)
	}
	if _, err := c.Invoke(ctx, "/nostatus", nil); !errors.As(err, &s) || s.Code != Internal {
		t.Errorf("no status = %v", err)
	}
	if _, err := c.Invoke(ctx, "/http500", nil); !Retryable(err) {
		t.Errorf("HTTP 503 = %v", err)
	}
	short, cancel2 := context.WithTimeout(t.Context(), 100*time.Millisecond)
	defer cancel2()
	if _, err := c.Invoke(short, "/slow", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("slow = %v", err)
	}
}

func TestTimeout(t *testing.T) {
	for d, want := range map[time.Duration]string{0: "1n", time.Second: "1000000u", 2 * time.Minute: "120000m", 1000 * time.Hour: "3600000S"} {
		if got := timeout(d); got != want {
			t.Errorf("timeout(%v) = %s, want %s", d, got, want)
		}
	}
}

func TestReadMessageGrows(t *testing.T) {
	c := &Client{maxRecv: 64 << 20}
	// A prefix that promises 60 MiB, followed by 3 bytes, must fail without
	// allocating the 60 MiB.
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := c.readMessage(bytes.NewReader([]byte{0, 0x03, 0xC0, 0, 0, 1, 2, 3}))
	runtime.ReadMemStats(&after)
	if !errors.Is(err, io.ErrUnexpectedEOF) {
		t.Fatalf("readMessage() = %v, want io.ErrUnexpectedEOF", err)
	}
	if grew := after.TotalAlloc - before.TotalAlloc; grew > 4<<20 {
		t.Fatalf("a truncated message allocated %d bytes", grew)
	}
	// A message longer than the first allocation arrives whole.
	payload := bytes.Repeat([]byte{7}, 3<<20+5)
	frame := binary.BigEndian.AppendUint32([]byte{0}, uint32(len(payload)))
	msg, err := c.readMessage(io.MultiReader(bytes.NewReader(frame), iotest.HalfReader(bytes.NewReader(payload))))
	if err != nil || !bytes.Equal(msg, payload) {
		t.Fatalf("readMessage() = %d bytes, %v", len(msg), err)
	}
}
