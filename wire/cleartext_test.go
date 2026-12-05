// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
)

// serveCleartext reads the startup message, asks for the password in the
// clear, and sends on got the password the client answered with, or nothing
// if it hung up instead.
func serveCleartext(server net.Conn) <-chan string {
	got := make(chan string, 1)
	go func() {
		defer close(got)
		var length [4]byte
		if _, err := io.ReadFull(server, length[:]); err != nil {
			return
		}
		if _, err := io.ReadFull(server, make([]byte, binary.BigEndian.Uint32(length[:])-4)); err != nil {
			return
		}
		if _, err := server.Write(authRequest(authCleartext, nil)); err != nil {
			return
		}
		var header [5]byte
		if _, err := io.ReadFull(server, header[:]); err != nil || header[0] != 'p' {
			return
		}
		body := make([]byte, binary.BigEndian.Uint32(header[1:])-4)
		if _, err := io.ReadFull(server, body); err != nil {
			return
		}
		got <- strings.TrimSuffix(string(body), "\x00")
		_ = server.Close()
	}()
	return got
}

// Under the default sslmode=prefer, someone in the path could refuse TLS and
// ask for the password in the clear, and it was sent.
func TestCleartextPasswordRefusedOverAnOpenConnection(t *testing.T) {
	var server net.Conn
	config := kerberosConfig(t, "host=db.example user=u password=s3cret sslmode=disable", &server)
	got := serveCleartext(server)
	_, err := Connect(t.Context(), config)
	if !errors.Is(err, ErrCleartextPassword) || !errors.Is(err, ErrRequireAuth) {
		t.Fatalf("Connect() = %v, want ErrCleartextPassword", err)
	}
	if password, sent := <-got; sent {
		t.Fatalf("the server was sent the password %q", password)
	}
}

// require_auth that names password lets a server that wants it have it.
func TestCleartextPasswordAllowedByRequireAuth(t *testing.T) {
	var server net.Conn
	config := kerberosConfig(t, "host=db.example user=u password=s3cret sslmode=disable require_auth=password,scram-sha-256", &server)
	got := serveCleartext(server)
	_, _ = Connect(t.Context(), config)
	if password := <-got; password != "s3cret" {
		t.Fatalf("the server was sent %q, want the password", password)
	}
}

func TestPrivateConnections(t *testing.T) {
	for _, c := range []struct {
		addr net.Addr
		want bool
	}{
		{&net.UnixAddr{Name: "/run/postgresql/.s.PGSQL.5432", Net: "unix"}, true},
		{&net.TCPAddr{IP: net.IPv4(127, 0, 0, 1)}, true},
		{&net.TCPAddr{IP: net.IPv6loopback}, true},
		{&net.TCPAddr{IP: net.IPv4(10, 0, 0, 5)}, false},
	} {
		conn := standIn(addrConn{remote: c.addr}, &Config{})
		if got := conn.local(); got != c.want {
			t.Errorf("local() over %v = %v, want %v", c.addr, got, c.want)
		}
	}
}

type addrConn struct {
	net.Conn
	remote net.Addr
}

func (c addrConn) RemoteAddr() net.Addr { return c.remote }
