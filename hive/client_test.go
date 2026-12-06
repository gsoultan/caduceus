// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"bufio"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"net"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/internal/thrift"
)

// fakeServer is a HiveServer2 that speaks just enough of TCLIService over
// SASL PLAIN for the client's tests.
type fakeServer struct {
	t        *testing.T
	ln       net.Listener
	password string

	mu    sync.Mutex
	calls []string
	// reply, if set, overrides a method's reply; returning nil bytes
	// writes nothing and hangs up, returning raw writes those bytes as
	// the frame.
	reply func(method string, args thrift.Fields) (raw []byte, handled bool)
	// hold, if set, holds GetOperationStatus until the connection closes.
	hold bool
}

func newFakeServer(t *testing.T) *fakeServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{t: t, ln: ln, password: "secret"}
	go func() {
		for {
			c, err := ln.Accept()
			if err != nil {
				return
			}
			go s.serve(c)
		}
	}()
	t.Cleanup(func() { ln.Close() })
	return s
}

func (s *fakeServer) config() *Config {
	return &Config{Address: s.ln.Addr().String(), User: "alice", Password: s.password, Auth: AuthPlain, FetchSize: 2}
}

func (s *fakeServer) called() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]string(nil), s.calls...)
}

func readSASL(r io.Reader) (byte, []byte, error) {
	var h [5]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return 0, nil, err
	}
	b := make([]byte, binary.BigEndian.Uint32(h[1:]))
	_, err := io.ReadFull(r, b)
	return h[0], b, err
}

func (s *fakeServer) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	if _, mech, err := readSASL(r); err != nil || string(mech) != "PLAIN" {
		return
	}
	_, resp, err := readSASL(r)
	if err != nil {
		return
	}
	parts := strings.Split(string(resp), "\x00")
	if len(parts) != 3 || parts[2] != s.password {
		c.Write(saslMessage(saslBad, []byte("Error validating the login")))
		return
	}
	c.Write(saslMessage(saslComplete, nil))
	fetches := 0
	for {
		var h [4]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return
		}
		frame := make([]byte, binary.BigEndian.Uint32(h[:]))
		if _, err := io.ReadFull(r, frame); err != nil {
			return
		}
		tr := thrift.NewReader(bufio.NewReader(strings.NewReader(string(frame))), 1<<20)
		m, err := tr.MessageBegin()
		if err != nil {
			s.t.Error(err)
			return
		}
		args, err := tr.Struct()
		if err != nil {
			s.t.Error(err)
			return
		}
		s.mu.Lock()
		s.calls = append(s.calls, m.Name)
		reply, hold := s.reply, s.hold
		s.mu.Unlock()
		if reply != nil {
			if raw, ok := reply(m.Name, args.Struct(1)); ok {
				if raw == nil {
					return
				}
				c.Write(binary.BigEndian.AppendUint32(nil, uint32(len(raw))))
				c.Write(raw)
				continue
			}
		}
		if m.Name == "GetOperationStatus" && hold {
			io.Copy(io.Discard, r)
			return
		}
		var w thrift.Writer
		w.MessageBegin(m.Name, thrift.Reply, m.Seq)
		w.Field(thrift.Struct, 0)
		s.result(&w, m.Name, args.Struct(1), &fetches)
		w.FieldStop()
		c.Write(binary.BigEndian.AppendUint32(nil, uint32(len(w.B))))
		c.Write(w.B)
	}
}

func okStatus(w *thrift.Writer) {
	w.Field(thrift.Struct, 1)
	w.Field(thrift.I32, 1)
	w.I32(statusSuccess)
	w.FieldStop()
}

func writeOp(w *thrift.Writer, hasResult bool) {
	op := operation{id: handle{guid: []byte("op-guid"), secret: []byte("op-secret")}, hasResult: hasResult}
	op.write(w)
}

func (s *fakeServer) result(w *thrift.Writer, method string, req thrift.Fields, fetches *int) {
	switch method {
	case "OpenSession":
		okStatus(w)
		w.Field(thrift.I32, 2)
		w.I32(protocolV8)
		w.Field(thrift.Struct, 3)
		w.Field(thrift.Struct, 1)
		handle{guid: []byte("session-guid"), secret: []byte("session-secret")}.write(w)
		w.FieldStop()
	case "GetInfo":
		okStatus(w)
		w.Field(thrift.Struct, 2)
		w.Field(thrift.String, 1)
		w.String("FakeHive")
		w.FieldStop()
	case "ExecuteStatement":
		stmt := req.Str(2)
		if strings.Contains(stmt, "FAIL") {
			w.Field(thrift.Struct, 1)
			w.Field(thrift.I32, 1)
			w.I32(statusError)
			w.Field(thrift.String, 3)
			w.String("42S02")
			w.Field(thrift.I32, 4)
			w.I32(10001)
			w.Field(thrift.String, 5)
			w.String("Table not found 'nope'")
			w.FieldStop()
			break
		}
		okStatus(w)
		w.Field(thrift.Struct, 2)
		writeOp(w, !strings.HasPrefix(stmt, "CREATE"))
		*fetches = 0
	case "GetOperationStatus":
		okStatus(w)
		w.Field(thrift.I32, 2)
		w.I32(stateFinished)
	case "GetResultSetMetadata":
		okStatus(w)
		w.Field(thrift.Struct, 2)
		w.Field(thrift.List, 1)
		w.ListBegin(thrift.Struct, 3)
		for i, c := range []struct {
			name string
			typ  int32
		}{{"i", typeInt}, {"s", typeString}, {"ts", typeTimestamp}} {
			w.Field(thrift.String, 1)
			w.String(c.name)
			w.Field(thrift.Struct, 2)
			w.Field(thrift.List, 1)
			w.ListBegin(thrift.Struct, 1)
			w.Field(thrift.Struct, 1)
			w.Field(thrift.I32, 1)
			w.I32(c.typ)
			w.FieldStop()
			w.FieldStop()
			w.FieldStop()
			w.Field(thrift.I32, 3)
			w.I32(int32(i + 1))
			w.FieldStop()
		}
		w.FieldStop()
	case "FetchResults":
		okStatus(w)
		*fetches++
		n := 2
		if *fetches > 2 {
			n = 0
		}
		w.Field(thrift.Struct, 3)
		w.Field(thrift.I64, 1)
		w.I64(0)
		w.Field(thrift.List, 2)
		w.ListBegin(thrift.Struct, 0)
		w.Field(thrift.List, 3)
		w.ListBegin(thrift.Struct, 3)
		// i: values 1, 2 (then 3, 4), the second NULL.
		w.Field(thrift.Struct, 4)
		w.Field(thrift.List, 1)
		w.ListBegin(thrift.I32, n)
		for j := range n {
			w.I32(int32(2*(*fetches-1) + j + 1))
		}
		w.Field(thrift.String, 2)
		w.Binary([]byte{0b10})
		w.FieldStop()
		w.FieldStop()
		w.Field(thrift.Struct, 7)
		w.Field(thrift.List, 1)
		w.ListBegin(thrift.String, n)
		for range n {
			w.String("it's")
		}
		w.Field(thrift.String, 2)
		w.Binary(nil)
		w.FieldStop()
		w.FieldStop()
		w.Field(thrift.Struct, 7)
		w.Field(thrift.List, 1)
		w.ListBegin(thrift.String, n)
		for range n {
			w.String("2024-02-29 13:14:15.123456")
		}
		w.Field(thrift.String, 2)
		w.Binary(nil)
		w.FieldStop()
		w.FieldStop()
		w.FieldStop()
	default:
		okStatus(w)
	}
	w.FieldStop()
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestQuery(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	c, err := NewClient(s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	rows, err := c.Query(ctx, "SELECT ? FROM t", "x")
	if err != nil {
		t.Fatal(err)
	}
	if cols := rows.Columns(); len(cols) != 3 || cols[2].Type != "TIMESTAMP" {
		t.Fatalf("columns %+v", cols)
	}
	var got []any
	for rows.Next() {
		var i *int64
		var str string
		var ts time.Time
		if err := rows.Scan(&i, &str, &ts); err != nil {
			t.Fatal(err)
		}
		if str != "it's" || ts != time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC) {
			t.Fatalf("row %v %q %v", i, str, ts)
		}
		if i == nil {
			got = append(got, nil)
		} else {
			got = append(got, *i)
		}
	}
	if err := rows.Err(); err != nil {
		t.Fatal(err)
	}
	if want := []any{int64(1), nil, int64(3), nil}; len(got) != 4 || got[0] != want[0] || got[1] != nil || got[2] != want[2] || got[3] != nil {
		t.Fatalf("rows %v", got)
	}
	calls := strings.Join(s.called(), " ")
	if !strings.Contains(calls, "FetchResults FetchResults FetchResults CloseOperation") {
		t.Fatalf("calls %s", calls)
	}
	// The session went back to the pool, and is reused.
	if err := c.Exec(ctx, "CREATE TABLE t (i INT)"); err != nil {
		t.Fatal(err)
	}
	if n := strings.Count(strings.Join(s.called(), " "), "OpenSession"); n != 1 {
		t.Fatalf("%d sessions", n)
	}
}

func TestServerError(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	conn, err := Connect(ctx, s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	_, err = conn.Query(ctx, "SELECT FAIL")
	var e *Error
	if !errors.As(err, &e) || e.SQLState != "42S02" || e.Code != 10001 || !strings.Contains(e.Message, "Table not found") {
		t.Fatalf("error %v", err)
	}
	if err := conn.Ping(ctx); err != nil {
		t.Fatalf("the session should survive an error: %v", err)
	}
}

func TestAuthError(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	cfg := s.config()
	cfg.Password = "wrong-password"
	_, err := Connect(ctx, cfg)
	var e *AuthError
	if !errors.As(err, &e) || !strings.Contains(e.Message, "Error validating") {
		t.Fatalf("error %v", err)
	}
	if strings.Contains(err.Error(), "wrong-password") {
		t.Fatal("the password is in the error")
	}
}

func TestBusy(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	conn, err := Connect(ctx, s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	rows, err := conn.Query(ctx, "SELECT 1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := conn.Query(ctx, "SELECT 2"); !errors.Is(err, ErrBusy) {
		t.Fatalf("error %v", err)
	}
	rows.Close()
	if err := conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestMalformedReply(t *testing.T) {
	for name, raw := range map[string][]byte{
		"garbage": []byte("\x80\x01\x00\x02\xff\xff\xff\xff"),
		"wrong seq": func() []byte {
			var w thrift.Writer
			w.MessageBegin("GetInfo", thrift.Reply, 99)
			w.FieldStop()
			return w.B
		}(),
		"no result": func() []byte {
			var w thrift.Writer
			w.MessageBegin("GetInfo", thrift.Reply, 2)
			w.FieldStop()
			return w.B
		}(),
		"trailing": func() []byte {
			var w thrift.Writer
			w.MessageBegin("GetInfo", thrift.Reply, 2)
			w.FieldStop()
			return append(w.B, 0)
		}(),
		"hang up":      nil,
		"deep nesting": append(func() []byte { var w thrift.Writer; w.MessageBegin("GetInfo", thrift.Reply, 2); return w.B }(), []byte(strings.Repeat("\x0c\x00\x01", 100))...),
	} {
		t.Run(name, func(t *testing.T) {
			s := newFakeServer(t)
			ctx := testContext(t)
			s.mu.Lock()
			s.reply = func(method string, _ thrift.Fields) ([]byte, bool) {
				return raw, method == "GetInfo"
			}
			s.mu.Unlock()
			c, err := NewClient(s.config())
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if err := c.Ping(ctx); err == nil {
				t.Fatal("no error")
			}
			// The broken session is dropped, and the next one works.
			s.mu.Lock()
			s.reply = nil
			s.mu.Unlock()
			if err := c.Ping(ctx); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestTooLarge(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	s.mu.Lock()
	s.reply = func(method string, _ thrift.Fields) ([]byte, bool) {
		if method != "GetInfo" {
			return nil, false
		}
		var w thrift.Writer
		w.MessageBegin("GetInfo", thrift.Reply, 2)
		w.Field(thrift.String, 9)
		w.String(strings.Repeat("x", 5000))
		w.FieldStop()
		return w.B, true
	}
	s.mu.Unlock()
	cfg := s.config()
	cfg.MaxMessageSize = 1000
	conn, err := Connect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if err := conn.Ping(ctx); !errors.Is(err, thrift.ErrTooLarge) {
		t.Fatalf("error %v", err)
	}
}

func TestCancelWhileWaiting(t *testing.T) {
	s := newFakeServer(t)
	s.mu.Lock()
	s.hold = true
	s.mu.Unlock()
	conn, err := Connect(testContext(t), s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
	defer cancel()
	start := time.Now()
	_, err = conn.Query(ctx, "SELECT slow()")
	if !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatalf("took %v", time.Since(start))
	}
	if conn.t.broken() == nil {
		t.Fatal("an interrupted call should break the connection")
	}
}

func TestSASLStatuses(t *testing.T) {
	for name, reply := range map[string][]byte{
		"not sasl":   []byte("HTTP/1.1 400 Bad Request\r\n\r\n"),
		"too long":   {saslComplete, 0x7f, 0, 0, 0},
		"error":      saslMessage(saslError, []byte("no such mechanism")),
		"hang up":    nil,
		"wrong code": saslMessage(saslOK, []byte("challenge")),
	} {
		t.Run(name, func(t *testing.T) {
			ln, err := net.Listen("tcp", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer ln.Close()
			go func() {
				c, err := ln.Accept()
				if err != nil {
					return
				}
				defer c.Close()
				r := bufio.NewReader(c)
				readSASL(r)
				readSASL(r)
				c.Write(reply)
			}()
			_, err = Connect(testContext(t), &Config{Address: ln.Addr().String(), Password: "pw-value"})
			if err == nil {
				t.Fatal("no error")
			}
			if strings.Contains(err.Error(), "pw-value") {
				t.Fatal("the password is in the error")
			}
		})
	}
}

func TestBind(t *testing.T) {
	for _, c := range []struct {
		query string
		args  []any
		want  string
	}{
		{"SELECT ?", []any{"it's \\ \n"}, `SELECT 'it\'s \\ \n'`},
		{"SELECT '?', \"?\", `?`, ? -- ?\n/* ? */ ?", []any{1, nil}, "SELECT '?', \"?\", `?`, 1 -- ?\n/* ? */ NULL"},
		{`SELECT 'a\'?', ?`, []any{true}, `SELECT 'a\'?', TRUE`},
		{"SELECT ?, ?, ?", []any{1.5, float32(2), []byte{0xab}}, "SELECT 1.5, 2.0, unhex('ab')"},
		{"SELECT ?", []any{time.Date(2024, 1, 2, 3, 4, 5, 6000, time.FixedZone("x", 3600))}, "SELECT TIMESTAMP '2024-01-02 02:04:05.000006'"},
		{"SELECT ? FROM t WHERE x = '?'", nil, "SELECT ? FROM t WHERE x = '?'"},
	} {
		got, err := Bind(c.query, c.args...)
		if err != nil || got != c.want {
			t.Errorf("Bind(%q) = %q, %v; want %q", c.query, got, err, c.want)
		}
	}
	for _, c := range []struct {
		query string
		args  []any
	}{
		{"SELECT ?", []any{1, 2}},
		{"SELECT ?, ?", []any{1}},
		{"SELECT ?", []any{struct{}{}}},
	} {
		if _, err := Bind(c.query, c.args...); err == nil {
			t.Errorf("Bind(%q) with %d args: no error", c.query, len(c.args))
		}
	}
}

func FuzzBind(f *testing.F) {
	f.Add("SELECT ?, '?' -- ?\n", "it's")
	f.Add("/* ? ", "x")
	f.Add("`a``?` ?", "\\")
	f.Fuzz(func(t *testing.T, query, arg string) {
		out, err := Bind(query, arg)
		if err != nil {
			return
		}
		// The argument's literal round trips through the same scanner:
		// binding again finds the same placeholders, none inside it.
		before := strings.Count(query, "?")
		if strings.Count(out, "?") != before-1+strings.Count(arg, "?") {
			t.Fatalf("Bind(%q, %q) = %q", query, arg, out)
		}
	})
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("hive://bob:p%40ss@example.com/sales?auth=NOSASL&fetch_size=50&hive.exec.parallel=true&pool_max_conns=3")
	if err != nil {
		t.Fatal(err)
	}
	if c.Address != "example.com:10000" || c.User != "bob" || c.Password != "p@ss" || c.Auth != AuthNoSASL ||
		c.Database != "sales" || c.FetchSize != 50 || c.Settings["hive.exec.parallel"] != "true" || c.Limits.MaxConns != 3 {
		t.Fatalf("%+v", c)
	}
	c, err = ParseConfig("hives://[::1]/?transport=http&http_path=/gateway/cliservice")
	if err != nil {
		t.Fatal(err)
	}
	if c.Address != "[::1]:10001" || !c.HTTP || c.TLS == nil {
		t.Fatalf("%+v", c)
	}
	if u, err := c.endpoint(); err != nil || u != "https://[::1]:10001/gateway/cliservice" {
		t.Fatalf("endpoint %q %v", u, err)
	}
	for _, bad := range []string{
		"hive://", "mysql://h", "hive://h:0", "hive://h:99999", "hive://h?auth=KERBEROS",
		"hive://h?fetch_size=-1", "hive://a b", "hive://h/a/b", "hive://u:%zz@h", "hive://#",
		"hive://h?transport=grpc", "hive://h?tls=maybe", "hive://h?pool_max_conns=x",
	} {
		_, err := ParseConfig(bad)
		if !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, err := ParseConfig("hive://u:hunter2@h?bad=%zz"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("error %v", err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("hive://u:p@h:10000/db?auth=NOSASL&x=y")
	f.Add("hives://[::1]/?transport=http")
	f.Add("hive://#")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			return
		}
		if _, _, err := net.SplitHostPort(c.Address); err != nil {
			t.Fatalf("%q: address %q", s, c.Address)
		}
		if c.HTTP {
			if _, err := c.endpoint(); err != nil {
				t.Fatalf("%q: %v", s, err)
			}
		}
	})
}

// FuzzReplies feeds a session arbitrary replies: it must fail cleanly,
// never panic or hang.
func FuzzReplies(f *testing.F) {
	var w thrift.Writer
	w.MessageBegin("FetchResults", thrift.Reply, 3)
	w.Field(thrift.Struct, 0)
	okStatus(&w)
	w.FieldStop()
	w.FieldStop()
	f.Add(w.B)
	f.Add([]byte("\x80\x01\x00\x03\x00\x00\x00\x00\x00\x00\x00\x01\x0b\x00\x01\x00\x00\x00\x01x\x00"))
	f.Fuzz(func(t *testing.T, raw []byte) {
		r := thrift.NewReader(bufio.NewReader(strings.NewReader(string(raw))), 1<<16)
		s, err := r.Reply("FetchResults", 3)
		if err != nil {
			return
		}
		resp := s.Struct(0)
		_ = status(resp.Struct(1))
		cols, n, err := readBatch(resp.Struct(3), 0)
		if err != nil {
			return
		}
		meta := make([]Column, len(cols))
		for i := range meta {
			meta[i] = Column{Name: "c", typeID: typeTimestamp}
		}
		for i := range n {
			for j := range cols {
				_, _ = cols[j].value(&meta[j], i)
			}
		}
		_, _ = readColumns(resp.Struct(2))
	})
}
