// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"errors"
	"reflect"
	"testing"
)

func TestParseConfig(t *testing.T) {
	tests := []struct {
		in   string
		want Config
	}{
		{"pebble:///var/lib/kv", Config{Dir: "/var/lib/kv"}},
		{"pebble://data/kv", Config{Dir: "data/kv"}},
		{"pebble:data/kv", Config{Dir: "data/kv"}},
		{"PEBBLE:///a%20b", Config{Dir: "/a b"}},
		{"pebble:///C:/data", Config{Dir: "C:/data"}},
		{"pebble://?memory=true", Config{InMemory: true}},
		{"pebble:///kv?sync=false&read_only=1&must_exist=true&disable_wal=true", Config{Dir: "/kv", NoSync: true, ReadOnly: true, MustExist: true, DisableWAL: true}},
		{"pebble:///kv?cache_size=256MiB&memtable_size=64MB&max_open_files=500", Config{Dir: "/kv", CacheSize: 256 << 20, MemTableSize: 64e6, MaxOpenFiles: 500}},
		{"pebble:///kv?cache_size=1024", Config{Dir: "/kv", CacheSize: 1024}},
		{"pebble:///kv?compression=none", Config{Dir: "/kv", Compression: CompressionNone}},
		{"pebble:///kv?bloom_bits=0", Config{Dir: "/kv", BloomBits: -1}},
		{"pebble:///kv?bloom_bits=16", Config{Dir: "/kv", BloomBits: 16}},
		{"pebble:///kv?compression=fastest", Config{Dir: "/kv", Compression: CompressionFastest}},
		{"pebble:///kv?compression=balanced", Config{Dir: "/kv", Compression: CompressionBalanced}},
		{"pebble:///kv?compression=GOOD", Config{Dir: "/kv", Compression: CompressionGood}},
	}
	for _, tt := range tests {
		got, err := ParseConfig(tt.in)
		if err != nil {
			t.Errorf("%s: %v", tt.in, err)
			continue
		}
		if !reflect.DeepEqual(*got, tt.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", tt.in, *got, tt.want)
		}
	}
}

func TestParseConfigRefuses(t *testing.T) {
	for _, in := range []string{
		"",
		"/var/lib/kv",
		"redis://localhost",
		"pebble:",
		"pebble://",
		"pebble:///kv?memory=maybe",
		"pebble:///kv?unknown=1",
		"pebble:///kv?cache_size=lots",
		"pebble:///kv?cache_size=99999999999TiB",
		"pebble:///kv?memtable_size=8GiB",
		"pebble:///kv?max_open_files=-1",
		"pebble:///kv?compression=lzma",
		"pebble:///kv?bloom_bits=-3",
		"pebble:///kv?bloom_bits=99999",
		"pebble:///%zz",
		"pebble:///kv?a=%zz",
	} {
		if _, err := ParseConfig(in); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q: got %v, want ErrInvalidConnString", in, err)
		}
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("pebble:///var/lib/kv?cache_size=64MiB&sync=false")
	f.Add("pebble://?memory=true&compression=good")
	f.Add("pebble:///C:/x?memtable_size=4GiB")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err != nil {
			if !errors.Is(err, ErrInvalidConnString) {
				t.Fatalf("%q: %v does not wrap ErrInvalidConnString", s, err)
			}
			return
		}
		if c.Dir == "" && !c.InMemory {
			t.Fatalf("%q: no directory", s)
		}
		if c.CacheSize < 0 {
			t.Fatalf("%q: negative cache", s)
		}
	})
}

func TestFits(t *testing.T) {
	if !fits(0, make([]byte, 10), make([]byte, 100)) {
		t.Fatal("a small record does not fit")
	}
	if fits(int(maxBatch-20), make([]byte, 10), nil) {
		t.Fatal("a record past the limit fits")
	}
}
