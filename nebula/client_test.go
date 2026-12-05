// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package nebula

import (
	"bufio"
	"bytes"
	"context"
	"encoding/binary"
	"errors"
	"io"
	"math"
	"net"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/internal/thrift"
)

func readerOf(b []byte) *thrift.Reader {
	return thrift.NewReader(bufio.NewReader(bytes.NewReader(b)), 1<<20)
}

// roundTrip writes v as a Value and decodes it back.
func roundTrip(t *testing.T, v any) any {
	t.Helper()
	enc, err := encodeValue(v, 0)
	if err != nil {
		t.Fatalf("%#v: %v", v, err)
	}
	var w thrift.Writer
	enc(&w)
	f, err := readerOf(w.B).Struct()
	if err != nil {
		t.Fatal(err)
	}
	var d decoder
	got, err := d.value(f)
	if err != nil {
		t.Fatal(err)
	}
	return got
}

func TestValues(t *testing.T) {
	when := time.Date(2024, 2, 29, 13, 14, 15, 123456000, time.UTC)
	for _, c := range []struct{ in, want any }{
		{nil, nil},
		{NullBadType, NullBadType},
		{true, true},
		{7, int64(7)},
		{uint16(7), int64(7)},
		{float32(1.5), 1.5},
		{"it's", "it's"},
		{[]byte("raw"), "raw"},
		{Date{2024, 2, 29}, Date{2024, 2, 29}},
		{Time{1, 2, 3, 4}, Time{1, 2, 3, 4}},
		{when.In(time.FixedZone("x", 3600)), when},
		{Duration{Months: 1, Seconds: 2, Microseconds: 3}, Duration{Months: 1, Seconds: 2, Microseconds: 3}},
		{[]int{1, 2}, []any{int64(1), int64(2)}},
		{map[string]any{"a": []any{"b", nil}}, map[string]any{"a": []any{"b", nil}}},
	} {
		if got := roundTrip(t, c.in); !reflect.DeepEqual(got, c.want) {
			t.Errorf("%#v: %#v, want %#v", c.in, got, c.want)
		}
	}
	if got := roundTrip(t, math.Inf(-1)); got != math.Inf(-1) {
		t.Fatal(got)
	}
	for _, bad := range []any{struct{}{}, map[int]int{1: 1}, uint64(math.MaxUint64), time.Date(40000, 1, 1, 0, 0, 0, 0, time.UTC)} {
		if _, err := encodeValue(bad, 0); err == nil {
			t.Errorf("%#v: no error", bad)
		}
	}
	loop := []any{nil}
	loop[0] = loop
	if _, err := encodeValue(loop, 0); err == nil {
		t.Fatal("a cycle should not encode")
	}
}

// writeVertex writes a Vertex struct with one tag.
func writeVertex(w *thrift.Writer, id string) {
	w.Field(thrift.Struct, 1)
	w.Field(thrift.String, 5)
	w.String(id)
	w.FieldStop()
	w.Field(thrift.List, 2)
	w.ListBegin(thrift.Struct, 1)
	w.Field(thrift.String, 1)
	w.String("person")
	w.Field(thrift.Map, 2)
	w.MapBegin(thrift.String, thrift.Struct, 1)
	w.String("age")
	w.Field(thrift.I64, 3)
	w.I64(30)
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
}

func TestGraphValues(t *testing.T) {
	var w thrift.Writer
	// A DataSet with a vertex, an edge, a path and a geography.
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.String, 4)
	for _, n := range []string{"v", "e", "p", "g"} {
		w.String(n)
	}
	w.Field(thrift.List, 2)
	w.ListBegin(thrift.Struct, 1)
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.Struct, 4)
	// vertex
	w.Field(thrift.Struct, 9)
	writeVertex(&w, "a")
	w.FieldStop()
	// edge
	w.Field(thrift.Struct, 10)
	w.Field(thrift.Struct, 1)
	w.Field(thrift.String, 5)
	w.String("a")
	w.FieldStop()
	w.Field(thrift.Struct, 2)
	w.Field(thrift.String, 5)
	w.String("b")
	w.FieldStop()
	w.Field(thrift.I32, 3)
	w.I32(-5)
	w.Field(thrift.String, 4)
	w.String("knows")
	w.Field(thrift.I64, 5)
	w.I64(7)
	w.FieldStop()
	w.FieldStop()
	// path
	w.Field(thrift.Struct, 11)
	w.Field(thrift.Struct, 1)
	writeVertex(&w, "a")
	w.Field(thrift.List, 2)
	w.ListBegin(thrift.Struct, 1)
	w.Field(thrift.Struct, 1)
	writeVertex(&w, "b")
	w.Field(thrift.I32, 2)
	w.I32(5)
	w.Field(thrift.String, 3)
	w.String("knows")
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	// geography: a line string
	w.Field(thrift.Struct, 16)
	w.Field(thrift.Struct, 2)
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.Struct, 2)
	for _, c := range []float64{1, 2} {
		w.Field(thrift.Double, 1)
		w.Double(c)
		w.Field(thrift.Double, 2)
		w.Double(-c)
		w.FieldStop()
	}
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	w.FieldStop() // row
	w.FieldStop() // data set
	f, err := readerOf(w.B).Struct()
	if err != nil {
		t.Fatal(err)
	}
	var d decoder
	rs, err := d.dataSet(f)
	if err != nil {
		t.Fatal(err)
	}
	r := rs.Rows[0]
	person := []Tag{{Name: "person", Props: map[string]any{"age": int64(30)}}}
	want := []any{
		Vertex{ID: "a", Tags: person},
		Edge{Src: "a", Dst: "b", Type: -5, Name: "knows", Ranking: 7, Props: map[string]any{}},
		Path{Src: Vertex{ID: "a", Tags: person}, Steps: []Step{{Dst: Vertex{ID: "b", Tags: person}, Type: 5, Name: "knows", Props: map[string]any{}}}},
		Geography{LineString: []Coordinate{{1, -1}, {2, -2}}},
	}
	for i := range want {
		if !reflect.DeepEqual(r[i], want[i]) {
			t.Errorf("%s: %#v\nwant %#v", rs.Columns[i], r[i], want[i])
		}
	}
}

// fakeServer is a graphd that speaks just enough of the graph service.
type fakeServer struct {
	t  *testing.T
	ln net.Listener

	mu       sync.Mutex
	sessions map[int64]bool
	spaces   map[int64]string
	next     int64
	calls    []string
	execute  func(stmt string) (code int32, msg string)
	hang     bool
	raw      []byte
}

func newFakeServer(t *testing.T) *fakeServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{t: t, ln: ln, sessions: map[int64]bool{}, spaces: map[int64]string{}, next: 100}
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
	return &Config{Addresses: []string{s.ln.Addr().String()}, User: "root", Password: "nebula"}
}

func (s *fakeServer) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	for {
		var h [4]byte
		if _, err := io.ReadFull(r, h[:]); err != nil {
			return
		}
		frame := make([]byte, binary.BigEndian.Uint32(h[:]))
		if _, err := io.ReadFull(r, frame); err != nil {
			return
		}
		tr := readerOf(frame)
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
		hang, raw := s.hang, s.raw
		s.mu.Unlock()
		if m.Type == thrift.Oneway {
			continue
		}
		if hang {
			io.Copy(io.Discard, r)
			return
		}
		var w thrift.Writer
		if raw != nil {
			w.B = raw
		} else {
			w.MessageBegin(m.Name, thrift.Reply, m.Seq)
			w.Field(thrift.Struct, 0)
			s.result(&w, m.Name, args)
			w.FieldStop()
		}
		c.Write(binary.BigEndian.AppendUint32(nil, uint32(len(w.B))))
		c.Write(w.B)
	}
}

func (s *fakeServer) result(w *thrift.Writer, method string, args thrift.Fields) {
	s.mu.Lock()
	defer s.mu.Unlock()
	switch method {
	case "authenticate":
		if args.Str(2) != "nebula" {
			w.Field(thrift.I32, 1)
			w.I32(CodeBadUsernamePassword)
			w.Field(thrift.String, 2)
			w.String("Invalid password")
			break
		}
		s.next++
		s.sessions[s.next] = true
		w.Field(thrift.I32, 1)
		w.I32(0)
		w.Field(thrift.I64, 3)
		w.I64(s.next)
	default:
		id, _ := args.Int(1)
		stmt := args.Str(2)
		code, msg := int32(0), ""
		if !s.sessions[id] {
			code, msg = CodeSessionInvalid, "Session not existed!"
		} else if s.execute != nil {
			code, msg = s.execute(stmt)
		}
		w.Field(thrift.I32, 1)
		w.I32(code)
		w.Field(thrift.I64, 2)
		w.I64(250)
		if code != 0 {
			w.Field(thrift.String, 5)
			w.String(msg)
			break
		}
		if strings.HasPrefix(stmt, "USE ") {
			s.spaces[id] = strings.Trim(stmt[4:], "`")
		}
		// The reply names the session's space, as graphd's do.
		if sp := s.spaces[id]; sp != "" {
			w.Field(thrift.String, 4)
			w.String(sp)
		}
		w.Field(thrift.Struct, 3)
		w.Field(thrift.List, 1)
		w.ListBegin(thrift.String, 1)
		w.String("x")
		w.Field(thrift.List, 2)
		w.ListBegin(thrift.Struct, 1)
		w.Field(thrift.List, 1)
		w.ListBegin(thrift.Struct, 1)
		w.Field(thrift.String, 5)
		w.String(stmt)
		w.FieldStop()
		w.FieldStop()
		w.FieldStop()
	}
	w.FieldStop()
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestExecute(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	cfg := s.config()
	cfg.Space = "g`raph"
	c, err := NewClient(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	rs, err := c.Execute(ctx, "YIELD $p", map[string]any{"p": 1})
	if err != nil {
		t.Fatal(err)
	}
	if rs.Rows[0][0] != "YIELD $p" || rs.Latency != 250*time.Microsecond {
		t.Fatalf("%+v", rs)
	}
	s.mu.Lock()
	calls := strings.Join(s.calls, " ")
	s.mu.Unlock()
	if calls != "authenticate execute executeWithParameter" {
		t.Fatalf("calls %s", calls)
	}
}

func TestErrorsAndRetry(t *testing.T) {
	s := newFakeServer(t)
	ctx := testContext(t)
	s.mu.Lock()
	s.execute = func(stmt string) (int32, string) {
		if stmt == "bad" {
			return CodeSyntaxError, "SyntaxError: syntax error near `bad'"
		}
		return 0, ""
	}
	s.mu.Unlock()
	c, err := NewClient(s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	_, err = c.Execute(ctx, "bad", nil)
	var e *Error
	if !errors.As(err, &e) || e.Code != CodeSyntaxError {
		t.Fatalf("error %v", err)
	}
	// The server forgets every session: the client logs in again and
	// sends the statement once more.
	s.mu.Lock()
	s.sessions = map[int64]bool{}
	s.mu.Unlock()
	if _, err := c.Execute(ctx, "YIELD 1", nil); err != nil {
		t.Fatal(err)
	}
	s.mu.Lock()
	n := strings.Count(strings.Join(s.calls, " "), "authenticate")
	s.mu.Unlock()
	if n != 2 {
		t.Fatalf("%d logins", n)
	}
	cfg := s.config()
	cfg.Password = "wrong-secret"
	if _, err := Connect(ctx, cfg); !errors.As(err, &e) || e.Code != CodeBadUsernamePassword || strings.Contains(err.Error(), "wrong-secret") {
		t.Fatalf("error %v", err)
	}
}

func TestBrokenReplies(t *testing.T) {
	var w thrift.Writer
	w.MessageBegin("execute", thrift.Reply, 99)
	w.FieldStop()
	wrongSeq := w.B
	var x thrift.Writer
	x.MessageBegin("execute", thrift.Exception, 2)
	x.Field(thrift.String, 1)
	x.String("Invalid method name")
	x.FieldStop()
	for name, raw := range map[string][]byte{
		"garbage":   []byte("\x80\x01\x00\x02\xff\xff\xff\xff"),
		"wrong seq": wrongSeq,
		"exception": x.B,
		"huge":      append([]byte("\x80\x01\x00\x02\x00\x00\x00\x07execute\x00\x00\x00\x02\x0f\x00\x00\x0c"), 0x7f, 0xff, 0xff, 0xff),
	} {
		t.Run(name, func(t *testing.T) {
			s := newFakeServer(t)
			ctx := testContext(t)
			conn, err := Connect(ctx, s.config())
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close(ctx)
			s.mu.Lock()
			s.raw = raw
			s.mu.Unlock()
			if _, err := conn.Execute(ctx, "YIELD 1", nil); err == nil {
				t.Fatal("no error")
			} else {
				t.Log(err)
			}
		})
	}
}

func TestCancel(t *testing.T) {
	s := newFakeServer(t)
	conn, err := Connect(testContext(t), s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	s.mu.Lock()
	s.hang = true
	s.mu.Unlock()
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := conn.Execute(ctx, "slow", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	if time.Since(start) > 5*time.Second || conn.broken == nil {
		t.Fatal("the call should end promptly and break the connection")
	}
}

func TestFailover(t *testing.T) {
	s := newFakeServer(t)
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := dead.Addr().String()
	dead.Close()
	cfg := s.config()
	cfg.Addresses = []string{addr, s.ln.Addr().String()}
	for range 3 {
		conn, err := Connect(testContext(t), cfg)
		if err != nil {
			t.Fatal(err)
		}
		conn.Close(context.Background())
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("nebulas://root:p%40ss@h1,h2:9670/my_space?connect_timeout=5s&pool_max_conns=3")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.Addresses, " ") != "h1:9669 h2:9670" || c.User != "root" || c.Password != "p@ss" || c.Space != "my_space" ||
		c.TLS == nil || c.ConnectTimeout != 5*time.Second || c.Limits.MaxConns != 3 {
		t.Fatalf("%+v", c)
	}
	for _, bad := range []string{
		"nebula://", "neo4j://h", "nebula://h:0", "nebula://[:]", "nebula://h?x=1", "nebula://u:%zz@h",
		"nebula://h/a/b", "nebula://#", "nebula://h?tls=maybe", "nebula://a b", "nebula://h,", "nebula://h/a`b",
	} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, err := ParseConfig("nebula://u:hunter2@h?x=%zz"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatal(err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("nebula://u:p@h1:9669,h2/space?connect_timeout=1s")
	f.Add("nebulas://[::1]")
	f.Add("nebula://#")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			return
		}
		for _, a := range c.Addresses {
			if _, _, err := net.SplitHostPort(a); err != nil {
				t.Fatalf("%q: %q", s, a)
			}
		}
	})
}

// FuzzResponse decodes arbitrary execute replies: they must fail cleanly
// or decode, never panic.
func FuzzResponse(f *testing.F) {
	var w thrift.Writer
	w.MessageBegin("execute", thrift.Reply, 1)
	w.Field(thrift.Struct, 0)
	w.Field(thrift.Struct, 3)
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.String, 1)
	w.String("v")
	w.Field(thrift.List, 2)
	w.ListBegin(thrift.Struct, 1)
	w.Field(thrift.List, 1)
	w.ListBegin(thrift.Struct, 1)
	w.Field(thrift.Struct, 9)
	writeVertex(&w, "a")
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	w.FieldStop()
	f.Add(w.B)
	f.Fuzz(func(t *testing.T, b []byte) {
		s, err := readerOf(b).Reply("execute", 1)
		if err != nil {
			return
		}
		if data := s.Struct(0).Struct(3); data != nil {
			var d decoder
			_, _ = d.dataSet(data)
		}
	})
}
