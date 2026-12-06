// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package gremlin

import (
	"bufio"
	"context"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/big"
	"net"
	"net/http"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"
)

// fakeServer is a Gremlin server that answers each request with handle.
type fakeServer struct {
	t  *testing.T
	ln net.Listener

	mu       sync.Mutex
	handle   func(s *serverConn, req map[string]any)
	upgrade  func(w *bufio.Writer, key string) bool
	requests []map[string]any
}

type serverConn struct {
	conn net.Conn
	r    *bufio.Reader
}

func newFakeServer(t *testing.T, handle func(s *serverConn, req map[string]any)) *fakeServer {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	s := &fakeServer{t: t, ln: ln, handle: handle}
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
	return &Config{Address: s.ln.Addr().String(), User: "stephen", Password: "password"}
}

func (s *fakeServer) serve(c net.Conn) {
	defer c.Close()
	r := bufio.NewReader(c)
	req, err := http.ReadRequest(r)
	if err != nil {
		return
	}
	key := req.Header.Get("Sec-WebSocket-Key")
	w := bufio.NewWriter(c)
	s.mu.Lock()
	up := s.upgrade
	s.mu.Unlock()
	if up != nil {
		if !up(w, key) {
			w.Flush()
			return
		}
	} else {
		sum := sha1.Sum([]byte(key + websocketGUID))
		fmt.Fprintf(w, "HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: %s\r\n\r\n",
			base64.StdEncoding.EncodeToString(sum[:]))
	}
	w.Flush()
	sc := &serverConn{conn: c, r: r}
	for {
		op, payload, err := sc.read()
		if err != nil {
			return
		}
		if op == opClose {
			return
		}
		if op == opPing {
			sc.write(opPong, payload)
			continue
		}
		if op != opBinary {
			continue
		}
		n := int(payload[0])
		if string(payload[1:1+n]) != mimeType {
			s.t.Errorf("mime type %q", payload[1:1+n])
			return
		}
		var req map[string]any
		if err := json.Unmarshal(payload[1+n:], &req); err != nil {
			s.t.Error(err)
			return
		}
		s.mu.Lock()
		s.requests = append(s.requests, req)
		handle := s.handle
		s.mu.Unlock()
		handle(sc, req)
	}
}

// read reads a client frame, which must be masked.
func (sc *serverConn) read() (byte, []byte, error) {
	var h [2]byte
	if _, err := io.ReadFull(sc.r, h[:]); err != nil {
		return 0, nil, err
	}
	if h[1]&0x80 == 0 {
		return 0, nil, errors.New("an unmasked client frame")
	}
	n := uint64(h[1] & 0x7f)
	switch n {
	case 126:
		var b [2]byte
		io.ReadFull(sc.r, b[:])
		n = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		io.ReadFull(sc.r, b[:])
		n = binary.BigEndian.Uint64(b[:])
	}
	var mask [4]byte
	if _, err := io.ReadFull(sc.r, mask[:]); err != nil {
		return 0, nil, err
	}
	p := make([]byte, n)
	if _, err := io.ReadFull(sc.r, p); err != nil {
		return 0, nil, err
	}
	for i := range p {
		p[i] ^= mask[i&3]
	}
	return h[0] & 0x0f, p, nil
}

func (sc *serverConn) frame(fin bool, op byte, p []byte) {
	b := []byte{op}
	if fin {
		b[0] |= 0x80
	}
	switch {
	case len(p) < 126:
		b = append(b, byte(len(p)))
	case len(p) <= 0xffff:
		b = append(b, 126)
		b = binary.BigEndian.AppendUint16(b, uint16(len(p)))
	default:
		b = append(b, 127)
		b = binary.BigEndian.AppendUint64(b, uint64(len(p)))
	}
	sc.conn.Write(append(b, p...))
}

func (sc *serverConn) write(op byte, p []byte) { sc.frame(true, op, p) }

func reply(id any, code int, message string, data string) []byte {
	if data == "" {
		data = "null"
	}
	return []byte(fmt.Sprintf(`{"requestId":%q,"status":{"code":%d,"message":%q,"attributes":{"@type":"g:Map","@value":["exceptions",{"@type":"g:List","@value":["java.lang.RuntimeException"]}]}},"result":{"data":%s,"meta":{"@type":"g:Map","@value":[]}}}`,
		requestIDOf(id), code, message, data))
}

func requestIDOf(id any) string {
	if m, ok := id.(map[string]any); ok {
		return m["@value"].(string)
	}
	return fmt.Sprint(id)
}

func list(items ...string) string {
	return `{"@type":"g:List","@value":[` + strings.Join(items, ",") + `]}`
}

func testContext(t *testing.T) context.Context {
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestSubmitBatches(t *testing.T) {
	s := newFakeServer(t, func(sc *serverConn, req map[string]any) {
		id := req["requestId"]
		sc.write(opBinary, reply(id, 206, "", list(`{"@type":"g:Int64","@value":1}`, `"two"`)))
		// A ping between batches, and a fragmented final batch.
		sc.write(opPing, []byte("hi"))
		msg := reply(id, 200, "", list(`{"@type":"g:Double","@value":"NaN"}`))
		sc.frame(false, opText, msg[:10])
		sc.frame(true, opContinuation, msg[10:])
	})
	ctx := testContext(t)
	c, err := NewClient(s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	got, err := c.Submit(ctx, "g.V(x)", map[string]any{"x": int64(7), "names": []string{"a"}, "when": time.UnixMilli(5)})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 3 || got[0] != int64(1) || got[1] != "two" || !math.IsNaN(got[2].(float64)) {
		t.Fatalf("%#v", got)
	}
	s.mu.Lock()
	args := s.requests[0]["args"].(map[string]any)
	s.mu.Unlock()
	b := args["bindings"].(map[string]any)
	if fmt.Sprint(b["x"]) != "map[@type:g:Int64 @value:7]" || fmt.Sprint(b["when"]) != "map[@type:g:Date @value:5]" ||
		fmt.Sprint(b["names"]) != "map[@type:g:List @value:[a]]" || args["gremlin"] != "g.V(x)" {
		t.Fatalf("%v", args)
	}
	// The connection is reused.
	if _, err := c.Submit(ctx, "g.V()", nil); err != nil {
		t.Fatal(err)
	}
	if n := c.Stat().TotalConns(); n != 1 {
		t.Fatalf("%d connections", n)
	}
}

func TestAuthenticate(t *testing.T) {
	s := newFakeServer(t, func(sc *serverConn, req map[string]any) {
		id := req["requestId"]
		switch req["op"] {
		case "eval":
			sc.write(opBinary, reply(id, 407, "", ""))
		case "authentication":
			sasl := req["args"].(map[string]any)["sasl"].(string)
			if sasl != base64.StdEncoding.EncodeToString([]byte("\x00stephen\x00password")) {
				sc.write(opBinary, reply(id, 401, "Username and/or password are incorrect", ""))
				return
			}
			sc.write(opBinary, reply(id, 200, "", list(`true`)))
		}
	})
	ctx := testContext(t)
	conn, err := Connect(ctx, s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	if got, err := conn.Submit(ctx, "1", nil); err != nil || len(got) != 1 || got[0] != true {
		t.Fatalf("%v %v", got, err)
	}
	cfg := s.config()
	cfg.Password = "wrong-secret"
	conn2, err := Connect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn2.Close(ctx)
	_, err = conn2.Submit(ctx, "1", nil)
	var e *Error
	if !errors.As(err, &e) || e.Code != 401 || strings.Contains(err.Error(), "wrong-secret") {
		t.Fatalf("error %v", err)
	}
	cfg.User, cfg.Password = "", ""
	conn3, err := Connect(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer conn3.Close(ctx)
	if _, err := conn3.Submit(ctx, "1", nil); !errors.As(err, &e) || e.Code != 401 {
		t.Fatalf("error %v", err)
	}
}

func TestServerError(t *testing.T) {
	s := newFakeServer(t, func(sc *serverConn, req map[string]any) {
		if req["args"].(map[string]any)["gremlin"] == "fail" {
			sc.write(opBinary, reply(req["requestId"], 597, "boom", ""))
			return
		}
		sc.write(opBinary, reply(req["requestId"], 204, "", ""))
	})
	ctx := testContext(t)
	conn, err := Connect(ctx, s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	_, err = conn.Submit(ctx, "fail", nil)
	var e *Error
	if !errors.As(err, &e) || e.Code != 597 || e.Message != "boom" || len(e.Exceptions) != 1 {
		t.Fatalf("error %#v", err)
	}
	if got, err := conn.Submit(ctx, "ok", nil); err != nil || len(got) != 0 {
		t.Fatalf("the connection should survive: %v %v", got, err)
	}
	if err := conn.Ping(ctx); err != nil {
		t.Fatal(err)
	}
}

func TestStreamStops(t *testing.T) {
	s := newFakeServer(t, func(sc *serverConn, req map[string]any) {
		id := req["requestId"]
		for range 3 {
			sc.write(opBinary, reply(id, 206, "", list("1", "2")))
		}
		sc.write(opBinary, reply(id, 200, "", list("3")))
	})
	ctx := testContext(t)
	conn, err := Connect(ctx, s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(ctx)
	stop := errors.New("stop")
	seen := 0
	err = conn.Stream(ctx, "g.V()", nil, func(any) error {
		seen++
		return stop
	})
	if err != stop || seen != 1 {
		t.Fatalf("%v after %d", err, seen)
	}
	// The rest were read, so the next request starts clean.
	got, err := conn.Submit(ctx, "g.V()", nil)
	if err != nil || len(got) != 7 {
		t.Fatalf("%v %v", got, err)
	}
}

func TestBrokenReplies(t *testing.T) {
	for name, send := range map[string]func(sc *serverConn, id any){
		"close": func(sc *serverConn, _ any) {
			sc.write(opClose, append([]byte{0x03, 0xf3}, "going away"...))
		},
		"not json":      func(sc *serverConn, _ any) { sc.write(opBinary, []byte("nope")) },
		"other request": func(sc *serverConn, _ any) { sc.write(opBinary, reply("other", 200, "", "")) },
		"masked":        func(sc *serverConn, _ any) { sc.conn.Write([]byte{0x82, 0x81, 1, 2, 3, 4, 5}) },
		"reserved bits": func(sc *serverConn, _ any) { sc.conn.Write([]byte{0xf2, 0}) },
		"bad data": func(sc *serverConn, id any) {
			sc.write(opBinary, reply(id, 200, "", `{"@type":"g:Int32","@value":"x"}`))
		},
		"too large": func(sc *serverConn, _ any) { sc.conn.Write([]byte{0x82, 127, 0, 0, 0, 1, 0, 0, 0, 0}) },
		"orphan":    func(sc *serverConn, _ any) { sc.frame(true, opContinuation, []byte("x")) },
		"long ping": func(sc *serverConn, _ any) { sc.frame(true, opPing, make([]byte, 200)) },
		"huge bulk": func(sc *serverConn, id any) {
			sc.write(opBinary, reply(id, 200, "", `{"@type":"g:BulkSet","@value":["x",{"@type":"g:Int64","@value":9000000000}]}`))
		},
		"hang up": func(sc *serverConn, _ any) { sc.conn.Close() },
	} {
		t.Run(name, func(t *testing.T) {
			var mu sync.Mutex
			broken := true
			s := newFakeServer(t, func(sc *serverConn, req map[string]any) {
				mu.Lock()
				b := broken
				mu.Unlock()
				if b {
					send(sc, req["requestId"])
					return
				}
				sc.write(opBinary, reply(req["requestId"], 200, "", list("1")))
			})
			ctx := testContext(t)
			cfg := s.config()
			cfg.MaxMessageSize = 1 << 20
			c, err := NewClient(cfg)
			if err != nil {
				t.Fatal(err)
			}
			defer c.Close()
			if _, err := c.Submit(ctx, "g", nil); err == nil {
				t.Fatal("no error")
			} else {
				t.Log(err)
			}
			mu.Lock()
			broken = false
			mu.Unlock()
			if got, err := c.Submit(ctx, "g", nil); err != nil || len(got) != 1 {
				t.Fatalf("%v %v", got, err)
			}
		})
	}
}

func TestCancel(t *testing.T) {
	s := newFakeServer(t, func(sc *serverConn, req map[string]any) {})
	conn, err := Connect(testContext(t), s.config())
	if err != nil {
		t.Fatal(err)
	}
	defer conn.Close(context.Background())
	ctx, cancel := context.WithTimeout(context.Background(), 100*time.Millisecond)
	defer cancel()
	start := time.Now()
	if _, err := conn.Submit(ctx, "slow", nil); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("error %v", err)
	}
	if time.Since(start) > 5*time.Second {
		t.Fatal("took too long")
	}
	if conn.broken == nil {
		t.Fatal("an interrupted request should break the connection")
	}
}

func TestUpgradeRefused(t *testing.T) {
	for name, up := range map[string]func(w *bufio.Writer, key string) bool{
		"unauthorized": func(w *bufio.Writer, _ string) bool {
			w.WriteString("HTTP/1.1 401 Unauthorized\r\nContent-Length: 12\r\n\r\nUnauthorized")
			return false
		},
		"wrong accept": func(w *bufio.Writer, _ string) bool {
			w.WriteString("HTTP/1.1 101 Switching Protocols\r\nUpgrade: websocket\r\nConnection: Upgrade\r\nSec-WebSocket-Accept: nope\r\n\r\n")
			return false
		},
		"not found": func(w *bufio.Writer, _ string) bool {
			w.WriteString("HTTP/1.1 404 Not Found\r\nContent-Length: 0\r\n\r\n")
			return false
		},
	} {
		t.Run(name, func(t *testing.T) {
			s := newFakeServer(t, nil)
			s.mu.Lock()
			s.upgrade = up
			s.mu.Unlock()
			cfg := s.config()
			cfg.Password = "upgrade-secret"
			_, err := Connect(testContext(t), cfg)
			if err == nil || strings.Contains(err.Error(), "upgrade-secret") {
				t.Fatalf("error %v", err)
			}
			t.Log(err)
		})
	}
}

func TestSign(t *testing.T) {
	var got http.Header
	var mu sync.Mutex
	s := newFakeServer(t, nil)
	cfg := s.config()
	cfg.Header = http.Header{"X-Static": {"1"}}
	cfg.Sign = func(req *http.Request) error {
		mu.Lock()
		defer mu.Unlock()
		req.Header.Set("Authorization", "AWS4-HMAC-SHA256 test")
		got = req.Header.Clone()
		return nil
	}
	conn, err := Connect(testContext(t), cfg)
	if err != nil {
		t.Fatal(err)
	}
	conn.Close(context.Background())
	mu.Lock()
	defer mu.Unlock()
	if got.Get("X-Static") != "1" || got.Get("Sec-WebSocket-Key") == "" {
		t.Fatalf("%v", got)
	}
}

func decodeJSON(t *testing.T, s string) any {
	t.Helper()
	dec := json.NewDecoder(strings.NewReader(s))
	dec.UseNumber()
	var raw any
	if err := dec.Decode(&raw); err != nil {
		t.Fatal(err)
	}
	var d decoder
	v, err := d.decode(raw)
	if err != nil {
		t.Fatalf("%s: %v", s, err)
	}
	return v
}

func TestDecode(t *testing.T) {
	big1, _ := new(big.Int).SetString("123456789012345678901234567890", 10)
	for _, c := range []struct {
		in   string
		want any
	}{
		{`{"@type":"g:Int32","@value":7}`, int32(7)},
		{`{"@type":"gx:Int16","@value":-7}`, int16(-7)},
		{`{"@type":"gx:Byte","@value":7}`, int8(7)},
		{`{"@type":"g:Float","@value":1.5}`, float32(1.5)},
		{`{"@type":"g:Double","@value":"-Infinity"}`, math.Inf(-1)},
		{`{"@type":"gx:BigInteger","@value":123456789012345678901234567890}`, big1},
		{`{"@type":"gx:BigDecimal","@value":1.25}`, json.Number("1.25")},
		{`{"@type":"g:Date","@value":1500000000000}`, time.UnixMilli(1500000000000).UTC()},
		{`{"@type":"g:UUID","@value":"41d2e28a-20a4-4ab0-b379-d810dede3786"}`, "41d2e28a-20a4-4ab0-b379-d810dede3786"},
		{`{"@type":"gx:ByteBuffer","@value":"aGk="}`, []byte("hi")},
		{`{"@type":"g:Set","@value":[1,"a"]}`, []any{int64(1), "a"}},
		{`{"@type":"g:BulkSet","@value":["a",{"@type":"g:Int64","@value":2}]}`, []any{"a", "a"}},
		{`{"@type":"g:Map","@value":[{"@type":"g:T","@value":"id"},1,"name",["x"]]}`, map[any]any{T("id"): int64(1), "name": []any{"x"}}},
		{`{"@type":"janusgraph:RelationIdentifier","@value":{"relationId":"4r6-39s-4ip-3a8"}}`, RelationID("4r6-39s-4ip-3a8")},
		{`{"@type":"g:Edge","@value":{"id":{"@type":"g:Int32","@value":13},"label":"develops","inVLabel":"software","outVLabel":"person","inV":{"@type":"g:Int32","@value":10},"outV":{"@type":"g:Int32","@value":1},"properties":{"since":{"@type":"g:Property","@value":{"key":"since","value":{"@type":"g:Int32","@value":2009}}}}}}`,
			Edge{ID: int32(13), Label: "develops", InVLabel: "software", OutVLabel: "person", InV: int32(10), OutV: int32(1), Properties: map[string]any{"since": int32(2009)}}},
		{`{"@type":"g:Vertex","@value":{"id":1,"label":"person","properties":{"name":[{"@type":"g:VertexProperty","@value":{"id":0,"value":"marko","label":"name","properties":{"since":{"@type":"g:Int32","@value":1997}}}}]}}}`,
			Vertex{ID: int64(1), Label: "person", Properties: map[string][]VertexProperty{"name": {{ID: int64(0), Label: "name", Value: "marko", Properties: map[string]any{"since": int32(1997)}}}}}},
		{`{"@type":"g:Path","@value":{"labels":{"@type":"g:List","@value":[{"@type":"g:Set","@value":["a"]}]},"objects":{"@type":"g:List","@value":["x"]}}}`,
			Path{Labels: [][]string{{"a"}}, Objects: []any{"x"}}},
		{`{"@type":"g:Traverser","@value":{"bulk":{"@type":"g:Int64","@value":2},"value":"v"}}`, Traverser{Bulk: 2, Value: "v"}},
		{`{"@type":"gx:Duration","@value":"PT1H"}`, Typed{Type: "gx:Duration", Value: "PT1H"}},
	} {
		got := decodeJSON(t, c.in)
		if !reflect.DeepEqual(got, c.want) {
			t.Errorf("%s:\n got %#v\nwant %#v", c.in, got, c.want)
		}
	}
	// Keys Go cannot hash, even inside a comparable struct, become pointers.
	for _, key := range []string{
		`{"@type":"x:Unknown","@value":[1]}`,
		`{"@type":"g:Traverser","@value":{"bulk":{"@type":"g:Int64","@value":1},"value":{"@type":"g:List","@value":[1]}}}`,
		`{"@type":"g:Property","@value":{"key":"k","value":{"@type":"g:Map","@value":[]}}}`,
	} {
		m := decodeJSON(t, `{"@type":"g:Map","@value":[`+key+`,2]}`).(map[any]any)
		for k := range m {
			if reflect.TypeOf(k).Kind() != reflect.Pointer {
				t.Errorf("%s: key %#v", key, k)
			}
		}
	}
	// A vertex as a map key is not comparable, so it becomes a pointer.
	m := decodeJSON(t, `{"@type":"g:Map","@value":[{"@type":"g:Vertex","@value":{"id":1,"label":"person","properties":{}}},2]}`).(map[any]any)
	for k := range m {
		if v, ok := k.(*Vertex); !ok || v.ID != int64(1) {
			t.Fatalf("key %#v", k)
		}
	}
}

func TestEncode(t *testing.T) {
	for _, c := range []struct {
		in   any
		want string
	}{
		{nil, `null`},
		{"s", `"s"`},
		{3, `{"@type":"g:Int64","@value":3}`},
		{int32(3), `{"@type":"g:Int32","@value":3}`},
		{uint64(math.MaxUint64), `{"@type":"gx:BigInteger","@value":18446744073709551615}`},
		{math.Inf(1), `{"@type":"g:Double","@value":"Infinity"}`},
		{float32(0.5), `{"@type":"g:Float","@value":0.5}`},
		{[]byte("hi"), `{"@type":"gx:ByteBuffer","@value":"aGk="}`},
		{map[string]int{"a": 1}, `{"@type":"g:Map","@value":["a",{"@type":"g:Int64","@value":1}]}`},
		{[]any{true, T("id")}, `{"@type":"g:List","@value":[true,{"@type":"g:T","@value":"id"}]}`},
		{RelationID("x"), `{"@type":"janusgraph:RelationIdentifier","@value":{"relationId":"x"}}`},
	} {
		v, err := encode(c.in, 0)
		if err != nil {
			t.Fatal(err)
		}
		b, _ := json.Marshal(v)
		if string(b) != c.want {
			t.Errorf("%#v: %s, want %s", c.in, b, c.want)
		}
	}
	if _, err := encode(struct{}{}, 0); err == nil {
		t.Fatal("a struct should not encode")
	}
	loop := []any{nil}
	loop[0] = loop
	if _, err := encode(loop, 0); err == nil {
		t.Fatal("a cycle should not encode")
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("gremlins://u:p%40ss@db.example.com/gremlin?traversal_source=g2&evaluation_timeout=30s&pool_max_conns=2")
	if err != nil {
		t.Fatal(err)
	}
	if c.Address != "db.example.com:8182" || c.User != "u" || c.Password != "p@ss" || c.TLS == nil ||
		c.TLS.ServerName != "db.example.com" || c.TraversalSource != "g2" || c.EvaluationTimeout != 30*time.Second || c.Limits.MaxConns != 2 {
		t.Fatalf("%+v", c)
	}
	if u, _ := c.endpoint(); u.String() != "wss://db.example.com:8182/gremlin" {
		t.Fatal(u)
	}
	for _, bad := range []string{
		"gremlin://", "bolt://h", "gremlin://h:0", "gremlin://[:]", "gremlin://h?x=1", "gremlin://u:%zz@h",
		"gremlin://h?evaluation_timeout=x", "gremlin://#", "gremlin://h?tls=maybe", "gremlin://a b",
	} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q: %v", bad, err)
		}
	}
	if _, err := ParseConfig("gremlin://u:hunter2@h?x=%zz"); err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatal(err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("gremlin://u:p@h:8182/gremlin?traversal_source=g")
	f.Add("wss://[::1]/x")
	f.Add("gremlin://#")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			return
		}
		if _, err := c.endpoint(); err != nil {
			t.Fatalf("%q: %v", s, err)
		}
	})
}

// FuzzReply feeds a connection arbitrary reply bytes, frames and all: it
// must fail cleanly or decode, never panic or hang.
func FuzzReply(f *testing.F) {
	f.Add([]byte("\x82\x05hello"))
	f.Add(append([]byte{0x81, 126, 0, 60}, reply("x", 200, "", list("1"))[:60]...))
	f.Add([]byte(`{"@type":"g:Map","@value":[{"@type":"g:List","@value":[1]},2]}`))
	f.Add([]byte(`{"@type":"g:Map","@value":[{"@type":"x:Unknown","@value":[1]},2]}`))
	f.Fuzz(func(t *testing.T, data []byte) {
		client, server := net.Pipe()
		defer client.Close()
		go func() {
			server.Write(data)
			server.Close()
		}()
		c := &Conn{config: &Config{MaxMessageSize: 1 << 16}, conn: client, in: bufio.NewReader(client)}
		go io.Copy(io.Discard, server)
		msg, err := c.readMessage()
		if err != nil {
			msg = data
		}
		_ = c.deliver(msg, func(any) error { return nil })
	})
}
