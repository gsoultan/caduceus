// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build linux || darwin || freebsd || netbsd || openbsd || dragonfly

package liveness

import (
	"crypto/ecdsa"
	"crypto/elliptic"
	"crypto/rand"
	"crypto/tls"
	"crypto/x509"
	"errors"
	"io"
	"math/big"
	"net"
	"testing"
	"time"
)

// pair returns the two ends of a TCP connection.
func pair(t *testing.T) (client, server net.Conn) {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	accepted := make(chan net.Conn, 1)
	go func() {
		c, _ := ln.Accept()
		accepted <- c
	}()
	client, err = net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	server = <-accepted
	t.Cleanup(func() { client.Close(); server.Close() })
	return client, server
}

// settle gives what the server did time to reach the client's socket.
func settle() { time.Sleep(50 * time.Millisecond) }

func TestCheckIdle(t *testing.T) {
	client, _ := pair(t)
	if err := Check(client, client); err != nil {
		t.Fatalf("Check() on an idle connection = %v, want nil", err)
	}
}

func TestCheckHungUp(t *testing.T) {
	client, server := pair(t)
	server.Close()
	settle()
	if err := Check(client, client); !errors.Is(err, io.EOF) {
		t.Fatalf("Check() after the server hung up = %v, want io.EOF", err)
	}
}

func TestCheckUnasked(t *testing.T) {
	client, server := pair(t)
	if _, err := server.Write([]byte("an error packet")); err != nil {
		t.Fatal(err)
	}
	settle()
	if err := Check(client, client); !errors.Is(err, ErrUnasked) {
		t.Fatalf("Check() after unasked data = %v, want ErrUnasked", err)
	}
}

// TestCheckTLS proves that a TLS 1.3 session ticket, which a server sends
// after the handshake unasked, leaves the connection usable, and that a
// server that then hangs up is found through TLS.
func TestCheckTLS(t *testing.T) {
	client, server := pair(t)
	tlsServer := tls.Server(server, &tls.Config{Certificates: []tls.Certificate{certificate(t)}, MinVersion: tls.VersionTLS13})
	tlsClient := tls.Client(client, &tls.Config{InsecureSkipVerify: true, MinVersion: tls.VersionTLS13})
	done := make(chan error, 1)
	go func() { done <- tlsServer.Handshake() }()
	if err := tlsClient.Handshake(); err != nil {
		t.Fatal(err)
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	settle()
	if waiting, _ := peek(client); !waiting {
		t.Log("no session ticket was waiting; the TLS path is only partly exercised")
	}
	if err := Check(tlsClient, client); err != nil {
		t.Fatalf("Check() with only a session ticket waiting = %v, want nil", err)
	}
	tlsServer.Close()
	settle()
	if err := Check(tlsClient, client); err == nil {
		t.Fatal("Check() after the server closed TLS = nil, want an error")
	}
}

func certificate(t *testing.T) tls.Certificate {
	t.Helper()
	key, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	template := &x509.Certificate{SerialNumber: big.NewInt(1), NotBefore: time.Now().Add(-time.Hour), NotAfter: time.Now().Add(time.Hour), DNSNames: []string{"localhost"}}
	der, err := x509.CreateCertificate(rand.Reader, template, template, &key.PublicKey, key)
	if err != nil {
		t.Fatal(err)
	}
	return tls.Certificate{Certificate: [][]byte{der}, PrivateKey: key}
}
