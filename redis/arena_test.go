// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"bufio"
	"io"
	"reflect"
	"strconv"
	"strings"
	"testing"
)

func TestParseStringSlice(t *testing.T) {
	big := strings.Repeat("B", maxLine+10)
	for in, want := range map[string][]string{
		"*3\r\n$1\r\na\r\n$-1\r\n+ok\r\n":                                {"a", "", "ok"},
		"*2\r\n_\r\n$0\r\n\r\n":                                          {"", ""},
		"*2\r\n:5\r\n$" + strconv.Itoa(len(big)) + "\r\n" + big + "\r\n": {"5", big},
		"*0\r\n": {},
	} {
		r := reader{r: bufio.NewReaderSize(io.MultiReader(chunks(in+"+NEXT\r\n", 7)...), maxLine)}
		rep, err := parseStringSlice(&r)
		if err != nil || !rep.typed || !reflect.DeepEqual(rep.ss, want) {
			t.Errorf("%q: %q, %v", in[:min(len(in), 40)], rep.ss, err)
		}
		if v, err := r.reply(); v != "NEXT" || err != nil {
			t.Errorf("%q: the reply after = %v, %v", in[:min(len(in), 40)], v, err)
		}
	}
	// Many elements: the arena takes more than one chunk.
	var sb strings.Builder
	sb.WriteString("*3000\r\n")
	for i := range 3000 {
		v := strconv.Itoa(i) + strings.Repeat("x", i%50)
		sb.WriteString("$" + strconv.Itoa(len(v)) + "\r\n" + v + "\r\n")
	}
	r := reader{r: bufio.NewReaderSize(strings.NewReader(sb.String()), maxLine)}
	rep, err := parseStringSlice(&r)
	if err != nil || len(rep.ss) != 3000 {
		t.Fatal(len(rep.ss), err)
	}
	for i, s := range rep.ss {
		if s != strconv.Itoa(i)+strings.Repeat("x", i%50) {
			t.Fatalf("element %d is %q", i, s)
		}
	}
	// Not an array; an error in place.
	r = reader{r: bufio.NewReaderSize(strings.NewReader("-ERR no\r\n"), maxLine)}
	if rep, err := parseStringSlice(&r); err != nil || rep.typed {
		t.Errorf("an error reply: %+v, %v", rep, err)
	}
	for _, bad := range []string{"*2\r\n$5\r\nab\r\n", "*1\r\n$2\r\nabXY", "*99999999999\r\n"} {
		r := reader{r: bufio.NewReaderSize(strings.NewReader(bad), maxLine)}
		if _, err := parseStringSlice(&r); err == nil {
			t.Errorf("%q was read", bad)
		}
	}
}

func TestParseStringMapArena(t *testing.T) {
	r := reader{r: bufio.NewReaderSize(strings.NewReader("%3\r\n+a\r\n$1\r\n1\r\n$1\r\nb\r\n_\r\n:7\r\n#t\r\n"), maxLine)}
	rep, err := parseStringMap(&r)
	want := map[string]string{"a": "1", "b": "", "7": "true"}
	if err != nil || !reflect.DeepEqual(rep.m, want) {
		t.Fatalf("%v, %v", rep.m, err)
	}
}

func TestLiveMGetSetString(t *testing.T) {
	c := liveClient(t)
	ctx := t.Context()
	k := key(t, "m")
	t.Cleanup(func() { c.Del(t.Context(), k+"a", k+"b") })
	if err := c.SetString(ctx, k+"a", "A", 0); err != nil {
		t.Fatal(err)
	}
	big := strings.Repeat("z", bigArg+3)
	if err := c.SetString(ctx, k+"b", big, 0); err != nil {
		t.Fatal(err)
	}
	vs, err := c.MGet(ctx, k+"a", k+"missing", k+"b")
	if err != nil || !reflect.DeepEqual(vs, []string{"A", "", big}) {
		t.Fatalf("MGet = %d values, %v", len(vs), err)
	}
	if _, err := c.MGet(ctx); err == nil {
		t.Error("MGet of no keys was sent")
	}
}
