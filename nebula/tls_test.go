// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package nebula

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"net"
	"net/http/httptest"
	"testing"
	"time"
)

// TestTLSSeveralAddresses connects over TLS to one of several addresses
// with a config that names no server: the handshake verifies the host it
// dialed, where before it was refused for want of a name to verify.
func TestTLSSeveralAddresses(t *testing.T) {
	srv := httptest.NewUnstartedServer(nil)
	srv.StartTLS() // for its certificate, which is for 127.0.0.1
	defer srv.Close()
	roots := x509.NewCertPool()
	roots.AddCert(srv.Certificate())

	ln, err := tls.Listen("tcp", "127.0.0.1:0", srv.TLS)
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
			_ = c.(*tls.Conn).Handshake()
			c.Close() // hang up after the handshake: login then fails
		}
	}()

	config := &Config{
		Addresses:      []string{ln.Addr().String(), ln.Addr().String()},
		TLS:            &tls.Config{RootCAs: roots},
		ConnectTimeout: 5 * time.Second,
	}
	_, err = Connect(context.Background(), config)
	var ce *ConnError
	if errors.As(err, &ce) && ce.Op == "tls handshake" {
		t.Fatalf("the handshake failed: %v", err)
	}
	if err == nil {
		t.Fatal("a login to a server that hung up succeeded")
	}
	if config.TLS.ServerName != "" {
		t.Errorf("the caller's config was changed: ServerName %q", config.TLS.ServerName)
	}
}

// TestNextAddressWraps starts a connection at the address the count names
// once it passes 1<<31, which as an int on a 32-bit platform is negative.
func TestNextAddressWraps(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	ln.Close() // refused: only which address is tried first matters
	config := &Config{Addresses: []string{ln.Addr().String(), ln.Addr().String(), ln.Addr().String()}, ConnectTimeout: time.Second}
	config.next.Store(1<<32 - 2)
	for range 3 {
		if _, err := Connect(context.Background(), config); err == nil {
			t.Fatal("connected to a closed port")
		}
	}
}
