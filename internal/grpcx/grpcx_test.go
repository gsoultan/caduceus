// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package grpcx

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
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
