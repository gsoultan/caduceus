// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"bytes"
	"context"
	"net"
	"slices"
	"strings"
	"testing"
	"time"
)

func TestParseConfigHosts(t *testing.T) {
	c, err := ParseConfig("clickhouse://u:p,w@db1:9001,db2,[::1]:9003/analytics?connection_open_strategy=round_robin&secure=true")
	if err != nil {
		t.Fatal(err)
	}
	want := []Address{{"db2", 0}, {"::1", 9003}}
	if c.Host != "db1" || c.Port != 9001 || c.Password != "p,w" || c.Database != "analytics" || !slices.Equal(c.Fallbacks, want) || c.OpenStrategy != OpenRoundRobin {
		t.Fatalf("%+v", c)
	}
	if _, err := ParseConfig("clickhouse://db1,db2/?connection_open_strategy=sideways"); err == nil {
		t.Error("an unknown strategy was taken")
	}
	if _, err := ParseConfig("clickhouse://db1,db2:x/"); err == nil {
		t.Error("a port that is not a number was taken")
	}
}

func TestServers(t *testing.T) {
	c := &Config{Host: "a", Fallbacks: []Address{{"b", 9001}, {"", 0}}, TLS: nil}
	if got := c.servers(); !slices.Equal(got, []Address{{"a", 9000}, {"b", 9001}, {"localhost", 9000}}) {
		t.Errorf("in order: %v", got)
	}
	c.OpenStrategy = OpenRoundRobin
	starts := map[string]bool{}
	for range 3 {
		starts[c.servers()[0].Host] = true
	}
	if len(starts) != 3 {
		t.Errorf("round robin started at %v", starts)
	}
	c.OpenStrategy = OpenRandom
	if got := c.servers(); len(got) != 3 {
		t.Errorf("random: %v", got)
	}
}

// TestConnectFallsBack connects past a server that refuses the connection.
func TestConnectFallsBack(t *testing.T) {
	dead, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	deadAddr := dead.Addr().(*net.TCPAddr)
	dead.Close()
	c := &Config{Host: "127.0.0.1", Port: deadAddr.Port, Fallbacks: []Address{{"127.0.0.1", deadAddr.Port}}, DialTimeout: time.Second}
	_, err = ConnectConfig(context.Background(), c)
	if err == nil || !strings.Contains(err.Error(), "no server could be reached") {
		t.Fatalf("every server dead: %v", err)
	}
}

// captureConn records what is written.
type captureConn struct {
	replyConn
	written bytes.Buffer
}

func (c *captureConn) Write(b []byte) (int, error) { return c.written.Write(b) }

func TestQueryOptions(t *testing.T) {
	capture := &captureConn{replyConn: replyConn{r: bytes.NewReader(nil)}}
	c := fakeConn(nil)
	c.netConn = capture
	c.config = &Config{Settings: map[string]string{"max_threads": "2", "readonly": "1"}}
	c.settings = encodeSettings(c.config.Settings, false)
	ctx := WithSettings(WithQueryID(context.Background(), "the-id"), map[string]string{"max_threads": "8"})
	if err := c.sendQuery(ctx, "SELECT 1", nil); err != nil {
		t.Fatal(err)
	}
	w := capture.written.String()
	for _, want := range []string{"\x06the-id", "\x0bmax_threads\x01\x018", "\x08readonly\x01\x011", settingJSONAsString + "\x00\x011", "\x08SELECT 1"} {
		if !strings.Contains(w, want) {
			t.Errorf("the query packet lacks %q: %q", want, w)
		}
	}
	if strings.Contains(w, "max_threads\x01\x012") {
		t.Error("the connection's max_threads went too")
	}
	capture.written.Reset()
	if err := c.sendQuery(context.Background(), "SELECT 2", nil); err != nil {
		t.Fatal(err)
	}
	if w := capture.written.String(); strings.Contains(w, "the-id") || !strings.Contains(w, "max_threads\x01\x012") {
		t.Errorf("a plain context: %q", w)
	}
	// A user's own value of a setting the driver sends is the user's.
	if b := encodeSettings(map[string]string{settingJSONQuote64: "1"}, false); bytes.Count(b, []byte(settingJSONQuote64)) != 1 {
		t.Errorf("%q", b)
	}
}

// A Batch's INSERT goes with async_insert off, not flagged important, unless
// the user set it; no other statement carries it.
func TestBatchSettingsTurnOffAsyncInsert(t *testing.T) {
	if b := encodeSettings(nil, false); bytes.Contains(b, []byte(settingAsyncInsert)) {
		t.Errorf("a query: %q", b)
	}
	if b := encodeSettings(nil, true); !bytes.Contains(b, []byte(settingAsyncInsert+"\x00\x010")) {
		t.Errorf("a batch: %q", b)
	}
	b := encodeSettings(map[string]string{settingAsyncInsert: "1"}, true)
	if bytes.Count(b, []byte(settingAsyncInsert)) != 1 || !bytes.Contains(b, []byte(settingAsyncInsert+"\x01\x011")) {
		t.Errorf("the user's own: %q", b)
	}
}

func TestBinaryType(t *testing.T) {
	for _, tc := range []struct {
		in   []byte
		want string
	}{
		{[]byte{0x0A}, "Int64"},
		{[]byte{0x1E, 0x23, 0x15}, "Array(Nullable(String))"},
		{[]byte{0x27, 0x15, 0x04}, "Map(String, UInt64)"},
		{[]byte{0x20, 2, 1, 'a', 0x09, 1, 'b', 0x15}, "Tuple(`a` Int32, `b` String)"},
		{[]byte{0x14, 3, 3, 'U', 'T', 'C'}, "DateTime64(3, 'UTC')"},
		{[]byte{0x17, 2, 1, 'x', 1, 1, 'y', 0xFE}, "Enum8('x' = 1, 'y' = -2)"},
		{[]byte{0x1A, 18, 4}, "Decimal(18, 4)"},
		{[]byte{0x2A, 2, 0x15, 0x04}, "Variant(String, UInt64)"},
		{[]byte{0x22, 0x1A}, "IntervalYear"},
		{[]byte{0x16, 5}, "FixedString(5)"},
	} {
		got, rest, err := binaryType(tc.in, 0)
		if err != nil || got != tc.want || len(rest) != 0 {
			t.Errorf("% x: %q %v %v, want %q", tc.in, got, rest, err, tc.want)
		}
		if _, err := parseType(got); err != nil {
			t.Errorf("%q does not parse: %v", got, err)
		}
	}
	for _, bad := range [][]byte{{}, {0x1E}, {0x16}, {0x99}, {0x20, 5}, bytes.Repeat([]byte{0x1E}, 100)} {
		if _, _, err := binaryType(bad, 0); err == nil {
			t.Errorf("% x decoded", bad)
		}
	}
}

func FuzzDecodeShared(f *testing.F) {
	f.Add([]byte{0x0A, 1, 0, 0, 0, 0, 0, 0, 0})
	f.Add([]byte{0x1E, 0x15, 2, 1, 'a', 0})
	f.Add([]byte{0x27, 0x15, 0x02, 1, 1, 'k', 7, 0})
	f.Fuzz(func(t *testing.T, b []byte) {
		_, _ = decodeShared(fakeConn(nil), b)
	})
}
