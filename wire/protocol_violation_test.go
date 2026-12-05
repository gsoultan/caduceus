// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"errors"
	"io"
	"net"
	"strconv"
	"strings"
	"testing"
)

// A protocol violation during login says what the server sent and where.
//
// It used to be the bare "caduceus/wire: protocol violation" from every one of
// the places a login can go wrong, so a connection through a pooler on port
// 6432 failed with nothing to say whether the pooler had sent a message out of
// place, a cancel key of the wrong length, or an offer of a protocol version it
// had not been asked for.
func TestLoginViolationSaysWhatTheServerSent(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer []byte
		want   []string
		// extra bounds the version, so that each case is one dial.
		extra string
	}{{
		name:   "a message out of place",
		answer: append(message(MsgAuthentication, be32bytes(authOK)), message(MsgCommandComplete, []byte("SELECT 1\x00"))...),
		want:   []string{"CommandComplete", "'C'", "before ReadyForQuery"},
	}, {
		name:   "a byte that is no message",
		answer: message('@', []byte{1, 2}),
		want:   []string{"'@'", "unknown"},
		// Asked for 3.2, a first byte that begins no startup message is
		// a refusal of the version, as CockroachDB's HTTP/2 answer is;
		// asked for 3.0, it is the protocol violation.
		extra: "&max_protocol_version=3.0",
	}, {
		name:   "a 3.0 cancel key of the wrong length",
		answer: loggedIn(32),
		want:   []string{"BackendKeyData", "32-byte cancel key", "protocol 3.0"},
		extra:  "&max_protocol_version=3.0",
	}, {
		name:   "an offer newer than the version asked for",
		answer: negotiation(3),
		want:   []string{"NegotiateProtocolVersion", "offered protocol 3.3", "asked for 3.2"},
	}, {
		name:   "a short NegotiateProtocolVersion",
		answer: message(MsgNegotiateProtocol, []byte{0, 0}),
		want:   []string{"NegotiateProtocolVersion", "2 bytes"},
	}, {
		name:   "an MD5 request with a short salt",
		answer: message(MsgAuthentication, be32bytes(authMD5), []byte{1, 2}),
		want:   []string{"MD5", "2-byte salt"},
	}, {
		name:   "a SCRAM step with no exchange begun",
		answer: message(MsgAuthentication, be32bytes(authSASLContinue), []byte("r=x")),
		want:   []string{"SASLContinue", "no SASL exchange"},
	}, {
		name:   "a short authentication request",
		answer: message(MsgAuthentication, []byte{0, 0}),
		want:   []string{"Authentication", "2 bytes"},
	}} {
		t.Run(tc.name, func(t *testing.T) {
			server := newStartupServer(t, func(ProtocolVersion, int) []byte { return tc.answer })
			extra := tc.extra
			if extra == "" {
				extra = "&min_protocol_version=3.2"
			}
			_, err := Connect(t.Context(), server.config(t, extra))
			if !errors.Is(err, ErrProtocol) {
				t.Fatalf("Connect = %v, want ErrProtocol", err)
			}
			for _, want := range tc.want {
				if !strings.Contains(err.Error(), want) {
					t.Errorf("Connect = %q, want it to say %q", err, want)
				}
			}
		})
	}
}

// A server that answers the TLS request with neither 'S' nor 'N' is named
// with what it answered.
func TestTLSAnswerViolationSaysWhatTheServerAnswered(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	go func() {
		for {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			var request [8]byte
			_, _ = io.ReadFull(conn, request[:])
			_, _ = conn.Write([]byte("E"))
			go func() { _, _ = io.Copy(io.Discard, conn); _ = conn.Close() }()
		}
	}()
	port := listener.Addr().(*net.TCPAddr).Port
	config, err := ParseConfig("postgres://u:p@127.0.0.1:" + strconv.Itoa(port) + "/db?sslmode=require")
	if err != nil {
		t.Fatal(err)
	}
	_, err = Connect(t.Context(), config)
	if !errors.Is(err, ErrProtocol) || !strings.Contains(err.Error(), `answered the TLS request with 'E'`) {
		t.Fatalf("Connect = %v, want a protocol violation naming the answer 'E'", err)
	}
}
