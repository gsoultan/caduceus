// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"runtime"
	"strconv"
	"testing"
	"time"
)

// startupServer is a server that answers each connection's startup packet
// with what answer returns for the version asked for, and records the
// versions asked for and the cancel requests received.
type startupServer struct {
	listener net.Listener
	asked    chan ProtocolVersion
	cancels  chan []byte
}

func newStartupServer(t *testing.T, answer func(asked ProtocolVersion, attempt int) []byte) *startupServer {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = listener.Close() })
	s := &startupServer{listener: listener, asked: make(chan ProtocolVersion, 16), cancels: make(chan []byte, 4)}
	go func() {
		for attempt := 0; ; {
			conn, err := listener.Accept()
			if err != nil {
				return
			}
			var header [8]byte
			if _, err := io.ReadFull(conn, header[:]); err != nil {
				_ = conn.Close()
				continue
			}
			rest := make([]byte, binary.BigEndian.Uint32(header[:4])-8)
			_, _ = io.ReadFull(conn, rest)
			code := binary.BigEndian.Uint32(header[4:])
			if code == cancelRequestCode {
				s.cancels <- rest
				_ = conn.Close()
				continue
			}
			s.asked <- ProtocolVersion(code)
			_, _ = conn.Write(answer(ProtocolVersion(code), attempt))
			attempt++
			// Held open for the client to close, as a server would.
			go func() { _, _ = io.Copy(io.Discard, conn); _ = conn.Close() }()
		}
	}()
	return s
}

func (s *startupServer) config(t *testing.T, extra string) *Config {
	t.Helper()
	port := s.listener.Addr().(*net.TCPAddr).Port
	config, err := ParseConfig("postgres://u:p@127.0.0.1:" + strconv.Itoa(port) + "/db?sslmode=disable" + extra)
	if err != nil {
		t.Fatal(err)
	}
	return config
}

// versionsAsked drains the versions asked for so far.
func (s *startupServer) versionsAsked() []ProtocolVersion {
	var asked []ProtocolVersion
	for {
		select {
		case v := <-s.asked:
			asked = append(asked, v)
		default:
			return asked
		}
	}
}

func message(kind byte, body ...[]byte) []byte {
	joined := bytes.Join(body, nil)
	out := append([]byte{kind}, binary.BigEndian.AppendUint32(nil, uint32(len(joined)+4))...)
	return append(out, joined...)
}

func be32bytes(n uint32) []byte { return binary.BigEndian.AppendUint32(nil, n) }

// loggedIn is a login that needs no password, with a cancel key of keyLen
// bytes.
func loggedIn(keyLen int) []byte {
	key := append(be32bytes(4242), bytes.Repeat([]byte{7}, keyLen)...)
	return bytes.Join([][]byte{
		message(MsgAuthentication, be32bytes(authOK)),
		message(MsgBackendKeyData, key),
		message(MsgReadyForQuery, []byte{TxIdle}),
	}, nil)
}

// negotiation is a NegotiateProtocolVersion offering minor version minor.
func negotiation(minor uint32) []byte {
	return message(MsgNegotiateProtocol, be32bytes(minor), be32bytes(0))
}

func refusal(code string) []byte {
	return message(MsgErrorResponse, []byte("SFATAL\x00C"+code+"\x00Mbad packet header\x00\x00"))
}

// PostgreSQL 18 and later speak 3.2: the connection asks for it, the server
// takes it, and its cancel key, 32 bytes where 3.0's is 4, goes whole into a
// cancel request.
func TestConnectSpeaks32WithAServerThatDoes(t *testing.T) {
	server := newStartupServer(t, func(ProtocolVersion, int) []byte { return loggedIn(32) })
	conn, err := Connect(t.Context(), server.config(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	if got := server.versionsAsked(); len(got) != 1 || got[0] != Protocol32 {
		t.Fatalf("asked for %v, want 3.2", got)
	}
	if conn.ProtocolVersion() != Protocol32 {
		t.Fatalf("speaks %s, want 3.2", conn.ProtocolVersion())
	}
	if err := conn.CancelRequest(t.Context()); err != nil {
		t.Fatal(err)
	}
	if request := <-server.cancels; len(request) != 4+32 || !bytes.Equal(request[4:], bytes.Repeat([]byte{7}, 32)) {
		t.Fatalf("cancel request carried %d bytes after its code, want the process ID and the 32-byte key", len(request))
	}
}

// A server before PostgreSQL 18 answers 3.2 with the newest it speaks, and
// the connection speaks that.
func TestConnectSpeaksWhatAnOlderServerOffers(t *testing.T) {
	server := newStartupServer(t, func(ProtocolVersion, int) []byte {
		return append(negotiation(0), loggedIn(4)...)
	})
	conn, err := Connect(t.Context(), server.config(t, ""))
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(t.Context())
	if conn.ProtocolVersion() != Protocol30 {
		t.Fatalf("speaks %s, want 3.0", conn.ProtocolVersion())
	}
	if got := server.versionsAsked(); len(got) != 1 {
		t.Fatalf("asked %d times, want once: an offer needs no second dial", len(got))
	}
}

// A pooler that knows only 3.0 refuses a startup packet asking for 3.2, as
// PgBouncer before 1.24 does with "bad packet header", and a server older than
// the NegotiateProtocolVersion message with 0A000. The connection asks once
// more, for 3.0, and speaks that.
//
// It used to fail with ErrProtocolVersion and leave the retry to the caller,
// who had to know to set max_protocol_version=3.0. Behind such a pooler every
// connection a pool opened failed, so an application sharing one database
// among many workers had none at all until someone changed every connection
// string.
func TestConnectFallsBackTo30WhenRefused32(t *testing.T) {
	for _, code := range []string{"08P01", "0A000"} {
		t.Run(code, func(t *testing.T) {
			server := newStartupServer(t, func(asked ProtocolVersion, _ int) []byte {
				if asked != Protocol30 {
					return refusal(code)
				}
				return loggedIn(4)
			})
			conn, err := Connect(t.Context(), server.config(t, ""))
			if err != nil {
				t.Fatalf("Connect = %v, want a connection speaking 3.0", err)
			}
			defer conn.Close(t.Context())
			if conn.ProtocolVersion() != Protocol30 {
				t.Fatalf("speaks %s, want 3.0", conn.ProtocolVersion())
			}
			if got := server.versionsAsked(); !equalVersions(got, []ProtocolVersion{Protocol32, Protocol30}) {
				t.Fatalf("asked for %v, want 3.2 and then 3.0", got)
			}
		})
	}
}

// CockroachDB tells protocols apart on one port by the startup packet, and
// hands a 3.2 one to its HTTP/2 server, which answers with a SETTINGS frame:
// that too is a refusal of 3.2.
func TestConnectFallsBackTo30WhenAnsweredInAnotherProtocol(t *testing.T) {
	settings := []byte("\x00\x00\x12\x04\x00\x00\x00\x00\x00\x00\x05\x00\x00@\x00")
	server := newStartupServer(t, func(asked ProtocolVersion, _ int) []byte {
		if asked != Protocol30 {
			return settings
		}
		return loggedIn(4)
	})
	conn, err := Connect(t.Context(), server.config(t, ""))
	if err != nil {
		t.Fatalf("Connect = %v, want a connection speaking 3.0", err)
	}
	defer conn.Close(t.Context())
	if conn.ProtocolVersion() != Protocol30 {
		t.Fatalf("speaks %s, want 3.0", conn.ProtocolVersion())
	}
	// With 3.0 not allowed, the refusal is the error.
	if _, err := Connect(t.Context(), server.config(t, "&min_protocol_version=3.2")); !errors.Is(err, ErrProtocolVersion) {
		t.Fatalf("Connect = %v, want ErrProtocolVersion", err)
	}
}

// The second ask is the last. Something that refuses 3.0 as well is not a
// pooler that knows only 3.0, and its answer to 3.0 is the error: no third
// dial, and no loop.
func TestConnectAsksFor30OnlyOnce(t *testing.T) {
	server := newStartupServer(t, func(ProtocolVersion, int) []byte { return refusal("08P01") })
	_, err := Connect(t.Context(), server.config(t, ""))
	var failure *Error
	if !errors.As(err, &failure) || failure.Code != "08P01" {
		t.Fatalf("Connect = %v, want the server's 08P01", err)
	}
	if got := server.versionsAsked(); !equalVersions(got, []ProtocolVersion{Protocol32, Protocol30}) {
		t.Fatalf("asked for %v, want 3.2 and then 3.0, once each", got)
	}
}

// What the second ask is refused with is the error, since it is the reason
// there is no connection: a pooler that takes 3.0 and then refuses the
// password says so, not that it refused 3.2.
func TestConnectReportsWhat30WasRefusedWith(t *testing.T) {
	server := newStartupServer(t, func(asked ProtocolVersion, _ int) []byte {
		if asked != Protocol30 {
			return refusal("08P01")
		}
		return refusal("28P01")
	})
	_, err := Connect(t.Context(), server.config(t, ""))
	var failure *Error
	if !errors.As(err, &failure) || failure.Code != "28P01" {
		t.Fatalf("Connect = %v, want the server's 28P01", err)
	}
}

// An error that is not about the version is not asked about again: a login
// refused by pg_hba.conf is refused whatever version is asked for.
func TestConnectDoesNotAskAgainForAnotherRefusal(t *testing.T) {
	server := newStartupServer(t, func(ProtocolVersion, int) []byte { return refusal("28000") })
	_, err := Connect(t.Context(), server.config(t, ""))
	var failure *Error
	if !errors.As(err, &failure) || failure.Code != "28000" {
		t.Fatalf("Connect = %v, want the server's 28000", err)
	}
	if got := server.versionsAsked(); len(got) != 1 {
		t.Fatalf("asked %d times, want once", len(got))
	}
}

// min_protocol_version and max_protocol_version bound what is asked for and
// what is accepted.
func TestConnectHonoursTheProtocolBounds(t *testing.T) {
	older := func(ProtocolVersion, int) []byte { return append(negotiation(0), loggedIn(4)...) }
	refusing := func(asked ProtocolVersion, _ int) []byte {
		if asked != Protocol30 {
			return refusal("08P01")
		}
		return loggedIn(4)
	}

	t.Run("max 3.0 asks for 3.0", func(t *testing.T) {
		server := newStartupServer(t, func(ProtocolVersion, int) []byte { return loggedIn(4) })
		conn, err := Connect(t.Context(), server.config(t, "&max_protocol_version=3.0"))
		if err != nil {
			t.Fatal(err)
		}
		_ = conn.Close(t.Context())
		if got := server.versionsAsked(); !equalVersions(got, []ProtocolVersion{Protocol30}) {
			t.Fatalf("asked for %v, want 3.0", got)
		}
	})
	t.Run("min 3.2 refuses an older server", func(t *testing.T) {
		server := newStartupServer(t, older)
		if _, err := Connect(t.Context(), server.config(t, "&min_protocol_version=3.2")); !errors.Is(err, ErrProtocolVersion) {
			t.Fatalf("Connect = %v, want ErrProtocolVersion", err)
		}
	})
	// This used to return the pooler's bare 08P01, so a caller testing for
	// ErrProtocolVersion missed a pooler that refused 3.2 outright, though
	// it caught a server that offered 3.0.
	t.Run("min 3.2 does not ask again", func(t *testing.T) {
		server := newStartupServer(t, refusing)
		_, err := Connect(t.Context(), server.config(t, "&min_protocol_version=latest"))
		if !errors.Is(err, ErrProtocolVersion) {
			t.Fatalf("Connect = %v, want ErrProtocolVersion", err)
		}
		var failure *Error
		if !errors.As(err, &failure) || failure.Code != "08P01" {
			t.Fatalf("Connect = %v, want the pooler's 08P01 within", err)
		}
		if got := server.versionsAsked(); len(got) != 1 {
			t.Fatalf("asked %d times, want once", len(got))
		}
	})
}

// What the server says of the version is held to the protocol.
func TestConnectRefusesAMalformedStartup(t *testing.T) {
	cases := map[string][]byte{
		"an offer of the version asked for":   append(negotiation(2), loggedIn(4)...),
		"a 32-byte key in protocol 3.0":       append(negotiation(0), loggedIn(32)...),
		"a key longer than 256 bytes":         loggedIn(257),
		"a key shorter than 4 bytes":          loggedIn(2),
		"a truncated NegotiateProtocol":       message(MsgNegotiateProtocol, be32bytes(0)),
		"a refusal after the login has begun": append(message(MsgAuthentication, be32bytes(authOK)), refusal("08P01")...),
	}
	for name, answer := range cases {
		t.Run(name, func(t *testing.T) {
			server := newStartupServer(t, func(ProtocolVersion, int) []byte { return answer })
			if conn, err := Connect(t.Context(), server.config(t, "")); err == nil {
				_ = conn.Close(t.Context())
				t.Fatal("Connect succeeded")
			}
			if got := server.versionsAsked(); len(got) != 1 {
				t.Fatalf("asked %d times, want once", len(got))
			}
		})
	}
}

func TestParseProtocolVersions(t *testing.T) {
	for _, bad := range []string{"min_protocol_version=3.1", "max_protocol_version=4", "min_protocol_version=3.2&max_protocol_version=3.0"} {
		if _, err := ParseConfig("postgres://u@h/db?" + bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s = %v, want ErrInvalidConnString", bad, err)
		}
	}
	config, err := ParseConfig("postgres://u@h/db?min_protocol_version=3.0&max_protocol_version=latest")
	if err != nil || config.MinProtocolVersion != Protocol30 || config.MaxProtocolVersion != Protocol32 {
		t.Fatalf("%+v, %v", config, err)
	}
	if _, sent := config.RuntimeParams["max_protocol_version"]; sent {
		t.Error("max_protocol_version would be sent to the server as a setting")
	}
	if Protocol32.String() != "3.2" {
		t.Errorf("Protocol32 prints as %s", Protocol32)
	}
}

func equalVersions(a, b []ProtocolVersion) bool {
	return len(a) == len(b) && (len(a) == 0 || bytes.Equal(versionBytes(a), versionBytes(b)))
}

func versionBytes(vs []ProtocolVersion) []byte {
	var out []byte
	for _, v := range vs {
		out = binary.BigEndian.AppendUint32(out, uint32(v))
	}
	return out
}

// Whoever answered the dial could name a message of a gigabyte in its first
// header, before it had proved to be the server, and the client allocated
// that much to read it. A login's messages are now held to a megabyte, and
// the connection's own limit applies only once it is logged in.
func TestConnectRefusesAHugeMessageBeforeLogin(t *testing.T) {
	header := append([]byte{MsgAuthentication}, be32bytes(1<<30)...)
	server := newStartupServer(t, func(ProtocolVersion, int) []byte { return header })
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	_, err := Connect(ctx, server.config(t, ""))
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrMessageTooLarge) {
		t.Fatalf("Connect = %v, want ErrMessageTooLarge", err)
	}
	if grown := after.TotalAlloc - before.TotalAlloc; grown > 64<<20 {
		t.Fatalf("allocated %d MiB for a header", grown>>20)
	}
}

// A NUL byte ends a string in the startup packet, and what followed it was
// read as parameters of their own: a user name could carry
// replication=database into a connection that never asked for one.
func TestConnectRefusesANulInTheStartupPacket(t *testing.T) {
	server := newStartupServer(t, func(ProtocolVersion, int) []byte { return loggedIn(4) })
	for name, set := range map[string]func(*Config){
		"user":     func(c *Config) { c.User = "u\x00replication\x00database" },
		"database": func(c *Config) { c.Database = "db\x00replication\x00database" },
		"value": func(c *Config) {
			c.RuntimeParams = map[string]string{"application_name": "a\x00replication\x00database"}
		},
		"name": func(c *Config) { c.RuntimeParams = map[string]string{"replication\x00database\x00x": "y"} },
	} {
		config := server.config(t, "")
		set(config)
		if _, err := Connect(t.Context(), config); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%s: Connect = %v, want ErrInvalidConnString", name, err)
		}
	}
	if got := server.versionsAsked(); len(got) != 0 {
		t.Errorf("%d startup packets were sent", len(got))
	}
	if _, err := ParseConfig("postgres://u%00replication%00database@127.0.0.1/db"); !errors.Is(err, ErrInvalidConnString) {
		t.Errorf("ParseConfig = %v, want ErrInvalidConnString", err)
	}
}
