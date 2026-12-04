// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"context"
	"errors"
	"net"
	"testing"
	"time"
)

// TestConnectTimeoutDefault proves a connection string without
// connect_timeout gets DefaultConnectTimeout, and that connect_timeout=0
// means no timeout, as in libpq.
func TestConnectTimeoutDefault(t *testing.T) {
	for _, tc := range []struct {
		conn string
		want time.Duration
	}{
		{"host=db user=u sslmode=disable", DefaultConnectTimeout},
		{"host=db user=u sslmode=disable connect_timeout=7", 7 * time.Second},
		{"host=db user=u sslmode=disable connect_timeout=0", 0},
	} {
		config, err := ParseConfig(tc.conn)
		if err != nil {
			t.Fatalf("ParseConfig(%q) = %v", tc.conn, err)
		}
		if got := config.connectTimeout(); got != tc.want {
			t.Errorf("ParseConfig(%q).connectTimeout() = %v, want %v", tc.conn, got, tc.want)
		}
	}
}

// TestConnectToSilentServer proves a server that accepts the connection and
// never answers fails Connect within the connection's timeout, though the
// context has no deadline.
func TestConnectToSilentServer(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			defer c.Close()
		}
	}()
	host, port, _ := net.SplitHostPort(ln.Addr().String())
	config, err := ParseConfig("host=" + host + " port=" + port + " user=u sslmode=disable")
	if err != nil {
		t.Fatal(err)
	}
	config.ConnectTimeout = 200 * time.Millisecond
	start := time.Now()
	_, err = Connect(context.Background(), config)
	if err == nil {
		t.Fatal("Connect() to a silent server = nil error")
	}
	if !errors.Is(err, context.DeadlineExceeded) && !Timeout(err) {
		t.Errorf("Connect() = %v, want a timeout", err)
	}
	if elapsed := time.Since(start); elapsed > 5*time.Second {
		t.Errorf("Connect() took %v", elapsed)
	}
}
