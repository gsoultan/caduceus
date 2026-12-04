// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"encoding/json"
	"reflect"
	"testing"

	"github.com/gsoultan/caduceus/cdc"
)

func TestHLC(t *testing.T) {
	a, err := parseHLC("1700000000000000000.0000000002")
	if err != nil || a.wall != 1700000000000000000 || a.logical != 2 || a.String() != "1700000000000000000.0000000002" {
		t.Fatalf("%+v %v", a, err)
	}
	b, _ := parseHLC("1700000000000000000")
	if !b.less(a) || a.less(b) || a.compare(a) != 0 || a.time().UnixNano() != 1700000000000000000 {
		t.Error("ordering")
	}
	for _, bad := range []string{"", "x", "-1.0", "1.-2", "1.x"} {
		if _, err := parseHLC(bad); err == nil {
			t.Errorf("%q parsed", bad)
		}
	}
}

func TestQuoteName(t *testing.T) {
	for in, want := range map[string]string{
		"t": "t", "public.t": "public.t", "Mixed": `"Mixed"`, `"Q".t`: `"Q".t`, "db.public.my-t": `db.public."my-t"`,
	} {
		if got := quoteName(in); got != want {
			t.Errorf("%s: %s", in, got)
		}
	}
}

func TestMessages(t *testing.T) {
	src := &ChangefeedSource{keys: map[string][]string{"db.public.t": {"id", "k"}}}
	msg := func(table, key, value string) {
		t.Helper()
		var tb, kb []byte
		if table != "" {
			tb, kb = []byte(table), []byte(key)
		}
		if err := src.message(tb, kb, []byte(value)); err != nil {
			t.Fatal(err)
		}
	}
	// Two changes of one transaction, one of a later one, out of order.
	msg("db.public.t", `[1, "a"]`, `{"after": {"id": 1, "k": "a", "v": 12345678901234567890}, "before": null, "updated": "20.0000000000"}`)
	msg("db.public.t", `[2, "b"]`, `{"after": null, "before": {"id": 2, "k": "b"}, "updated": "30.0000000000"}`)
	msg("db.public.t", `[1, "a"]`, `{"after": {"id": 1, "k": "a", "v": 2}, "before": {"id": 1, "k": "a", "v": 1}, "updated": "10.0000000000"}`)
	msg("", "", `{"resolved": "25.0000000000"}`)
	if len(src.pending) != 2 || len(src.held) != 1 {
		t.Fatalf("pending %d, held %d", len(src.pending), len(src.held))
	}
	first, second := src.pending[0], src.pending[1]
	if first.Op != cdc.Update || first.TxID != "10.0000000000" || first.Position != "" {
		t.Errorf("first: %+v", first)
	}
	if second.Op != cdc.Insert || second.Position != "25.0000000000" || second.After["v"] != json.Number("12345678901234567890") {
		t.Errorf("second: %+v", second)
	}
	if !reflect.DeepEqual(second.Key, map[string]any{"id": json.Number("1"), "k": "a"}) || second.Table != (cdc.Table{Database: "db", Schema: "public", Table: "t"}) {
		t.Errorf("key %v table %v", second.Key, second.Table)
	}
	src.pending = nil
	msg("", "", `{"resolved": "40.0000000000"}`)
	if len(src.pending) != 1 || src.pending[0].Op != cdc.Delete || src.pending[0].Position != "40.0000000000" || src.pending[0].Before["k"] != "b" {
		t.Errorf("delete: %+v", src.pending)
	}
	// After a restart from 40, a change at or before it is not handed on again.
	src.pending = nil
	msg("db.public.t", `[2, "b"]`, `{"after": null, "before": {"id": 2, "k": "b"}, "updated": "30.0000000000"}`)
	if len(src.held) != 0 {
		t.Error("a change before the resumed timestamp was held")
	}
	for _, bad := range [][3]string{{"db.public.t", "[1]", "{"}, {"db.public.t", "{", `{"updated": "100.0"}`}, {"db.public.t", "[1]", `{"updated": "x"}`}, {"", "", `{"resolved": "x"}`}} {
		var tb []byte
		if bad[0] != "" {
			tb = []byte(bad[0])
		}
		if err := src.message(tb, []byte(bad[1]), []byte(bad[2])); err == nil {
			t.Errorf("%v accepted", bad)
		}
	}
}

func FuzzMessage(f *testing.F) {
	f.Add([]byte("db.public.t"), []byte(`[1]`), []byte(`{"after": {"id": 1}, "updated": "1.0"}`))
	f.Add([]byte(nil), []byte(nil), []byte(`{"resolved": "2.0"}`))
	f.Fuzz(func(t *testing.T, table, key, value []byte) {
		src := &ChangefeedSource{keys: map[string][]string{"db.public.t": {"id"}}}
		_ = src.message(table, key, value)
	})
}
