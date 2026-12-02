// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"crypto/rand"
	"crypto/rsa"
	"crypto/x509"
	"encoding/binary"
	"encoding/pem"
	"errors"
	"io"
	"net"
	"strings"
	"testing"
	"time"
)

// A server, or whoever stands between the client and one, that answers as
// scripted. These tests are about what the client does with replies a real
// server never sends.

const fakeCaps = clientProtocol41 | clientSecureConnection | clientPluginAuth | clientLongPassword | clientTransactions

// fakeServer serves one connection with script and returns its address.
func fakeServer(t *testing.T, script func(conn net.Conn)) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	go func() {
		defer close(done)
		conn, err := listener.Accept()
		if err != nil {
			return
		}
		defer conn.Close()
		_ = conn.SetDeadline(time.Now().Add(10 * time.Second))
		script(conn)
	}()
	t.Cleanup(func() { _ = listener.Close(); <-done })
	return listener.Addr().String()
}

func packet(seq byte, payload []byte) []byte {
	out := []byte{byte(len(payload)), byte(len(payload) >> 8), byte(len(payload) >> 16), seq}
	return append(out, payload...)
}

// readClientPacket reads one packet the client sent, or nil at its end.
func readClientPacket(conn net.Conn) []byte {
	var header [4]byte
	if _, err := io.ReadFull(conn, header[:]); err != nil {
		return nil
	}
	payload := make([]byte, int(header[0])|int(header[1])<<8|int(header[2])<<16)
	if _, err := io.ReadFull(conn, payload); err != nil {
		return nil
	}
	return payload
}

func handshakePacket(caps uint32, plugin string) []byte {
	nonce := []byte("abcdefghijklmnopqrst")
	p := append([]byte{10}, "8.4.0-fake\x00"...)
	p = binary.LittleEndian.AppendUint32(p, 7)
	p = append(append(p, nonce[:8]...), 0)
	p = binary.LittleEndian.AppendUint16(p, uint16(caps))
	p = append(p, 45)
	p = binary.LittleEndian.AppendUint16(p, 2)
	p = binary.LittleEndian.AppendUint16(p, uint16(caps>>16))
	p = append(p, 21)
	p = append(p, make([]byte, 10)...)
	p = append(append(p, nonce[8:]...), 0)
	return append(append(p, plugin...), 0)
}

var okPayload = []byte{headerOK, 0, 0, 2, 0, 0, 0}

func fakeConnect(t *testing.T, addr, params string) (*Conn, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	return Connect(ctx, "mysql://root:s3cret!@"+addr+"/"+params)
}

// A key the client never asked for used to be taken as the server's, and the
// password encrypted to it: whoever answered the login, with TLS stripped from
// the handshake as the default mode allows, could read the password, though
// AllowPublicKeyRetrieval was off.
func TestUnsolicitedPublicKeyIsRefused(t *testing.T) {
	t.Parallel()
	key, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatal(err)
	}
	der, _ := x509.MarshalPKIXPublicKey(&key.PublicKey)
	keyPEM := pem.EncodeToMemory(&pem.Block{Type: "PUBLIC KEY", Bytes: der})
	sent := make(chan []byte, 1)
	addr := fakeServer(t, func(conn net.Conn) {
		_, _ = conn.Write(packet(0, handshakePacket(fakeCaps, pluginCachingSHA2)))
		readClientPacket(conn)
		_, _ = conn.Write(packet(2, append([]byte{headerAuthMore}, keyPEM...)))
		sent <- readClientPacket(conn)
	})
	conn, err := fakeConnect(t, addr, "")
	if err == nil {
		_ = conn.Close(context.Background())
		t.Fatal("logged in after an unsolicited public key")
	}
	if !strings.Contains(err.Error(), "did not ask") {
		t.Errorf("error = %v", err)
	}
	if got := <-sent; got != nil {
		t.Fatalf("the client answered an unsolicited key with %d bytes", len(got))
	}
}

// Bytes the server sent after its handshake, before TLS began, used to stay in
// the read buffer and be read as if TLS had carried them. Appended to the
// handshake, a forged OK logged the client in under any TLS mode.
func TestBytesBeforeTLSAreRefused(t *testing.T) {
	t.Parallel()
	addr := fakeServer(t, func(conn net.Conn) {
		forged := append(packet(0, handshakePacket(fakeCaps|clientSSL, pluginNative)), packet(2, okPayload)...)
		_, _ = conn.Write(forged)
		readClientPacket(conn)
		_, _ = io.Copy(io.Discard, conn)
	})
	conn, err := fakeConnect(t, addr, "?tls=required")
	if err == nil {
		_ = conn.Close(context.Background())
		t.Fatal("logged in on bytes sent before TLS")
	}
	if !strings.Contains(err.Error(), "before the TLS handshake") {
		t.Errorf("error = %v", err)
	}
}

// loggedIn serves a native-password login, then queries with reply.
func loggedIn(t *testing.T, reply func(conn net.Conn)) *Conn {
	t.Helper()
	addr := fakeServer(t, func(conn net.Conn) {
		_, _ = conn.Write(packet(0, handshakePacket(fakeCaps, pluginNative)))
		readClientPacket(conn)
		_, _ = conn.Write(packet(2, okPayload))
		reply(conn)
	})
	conn, err := fakeConnect(t, addr, "?tls=false")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = conn.Close(context.Background()) })
	return conn
}

func columnDefinition(name string) []byte {
	var p []byte
	for _, s := range []string{"def", "", "", "", name, name} {
		p = append(append(p, byte(len(s))), s...)
	}
	p = append(p, 0x0c, 33, 0, 255, 0, 0, 0, typeVarString, 0, 0, 0, 0, 0)
	return p
}

// An empty packet where a row or a reply belongs used to panic the client:
// the row reader and the result skipper indexed its first byte, and the reply
// to a refused LOCAL INFILE was parsed as an OK before its header was checked.
func TestEmptyPacketsAreErrorsNotPanics(t *testing.T) {
	t.Parallel()
	rows := func(conn net.Conn) {
		readClientPacket(conn)
		_, _ = conn.Write(append(append(append(packet(1, []byte{1}), packet(2, columnDefinition("a"))...), packet(3, []byte{headerEOF, 0, 0, 2, 0})...), packet(4, nil)...))
	}
	t.Run("row", func(t *testing.T) {
		t.Parallel()
		conn := loggedIn(t, rows)
		r, err := conn.Query(t.Context(), "SELECT a")
		if err != nil {
			t.Fatal(err)
		}
		for r.Next() {
		}
		if r.Err() == nil {
			t.Fatal("an empty row was read without an error")
		}
	})
	t.Run("skipped row", func(t *testing.T) {
		t.Parallel()
		conn := loggedIn(t, rows)
		if _, err := conn.Exec(t.Context(), "SELECT a"); err == nil {
			t.Fatal("an empty row was skipped without an error")
		}
	})
	t.Run("infile reply", func(t *testing.T) {
		t.Parallel()
		conn := loggedIn(t, func(conn net.Conn) {
			readClientPacket(conn)
			_, _ = conn.Write(packet(1, append([]byte{headerLocalInfile}, "/etc/passwd"...)))
			readClientPacket(conn)
			_, _ = conn.Write(packet(3, nil))
		})
		if _, err := conn.Exec(t.Context(), "LOAD DATA LOCAL INFILE 'x' INTO TABLE t"); !errors.Is(err, ErrLocalInfile) {
			t.Fatalf("Exec = %v, want ErrLocalInfile", err)
		}
	})
}
