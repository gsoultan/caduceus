// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"bytes"
	"encoding/binary"
	"math"
	"slices"
	"testing"
)

func testRing(hosts []*host, tokens ...int64) []ringEntry {
	ring := make([]ringEntry, len(tokens))
	for i, t := range tokens {
		ring[i] = ringEntry{token: t, host: hosts[i%len(hosts)]}
	}
	return ring
}

func addrs(hs []*host) []string {
	out := make([]string, len(hs))
	for i, h := range hs {
		out[i] = h.addr
	}
	return out
}

func TestPlaceReplicasSimple(t *testing.T) {
	hs := []*host{{addr: "a"}, {addr: "b"}, {addr: "c"}, {addr: "d"}}
	s := &Session{ring: testRing(hs, -300, -100, 100, 300, 500, 700, 900, 1100)}
	table := s.placeReplicas(parseReplication(map[string]string{"class": "org.apache.cassandra.locator.SimpleStrategy", "replication_factor": "2"}))
	if got := addrs(table[0]); !slices.Equal(got, []string{"a", "b"}) {
		t.Fatalf("position 0: %v", got)
	}
	if got := addrs(table[7]); !slices.Equal(got, []string{"d", "a"}) {
		t.Fatalf("position 7, wrapping: %v", got)
	}
	// More replicas asked than nodes: every node once.
	table = s.placeReplicas(parseReplication(map[string]string{"class": "SimpleStrategy", "replication_factor": "9"}))
	if got := addrs(table[2]); !slices.Equal(got, []string{"c", "d", "a", "b"}) {
		t.Fatalf("rf past the nodes: %v", got)
	}
}

func TestPlaceReplicasNetworkTopology(t *testing.T) {
	// dc1 has racks r1 (a, b) and r2 (c); dc2 has one node, e.
	a := &host{addr: "a", dc: "dc1", rack: "r1"}
	b := &host{addr: "b", dc: "dc1", rack: "r1"}
	c := &host{addr: "c", dc: "dc1", rack: "r2"}
	e := &host{addr: "e", dc: "dc2", rack: "r1"}
	s := &Session{ring: []ringEntry{{0, a}, {10, b}, {20, e}, {30, c}}}
	table := s.placeReplicas(parseReplication(map[string]string{"class": "NetworkTopologyStrategy", "dc1": "2", "dc2": "3"}))
	// From a: a (r1), b skipped for its rack while r2 is unseen, e for dc2,
	// c (r2); dc2's factor is bounded by its one node.
	if got := addrs(table[0]); !slices.Equal(got, []string{"a", "e", "c"}) {
		t.Fatalf("position 0: %v", got)
	}
	// rf 3 in dc1 over two racks: one rack holds two.
	table = s.placeReplicas(parseReplication(map[string]string{"class": "NetworkTopologyStrategy", "dc1": "3"}))
	if got := addrs(table[0]); !slices.Equal(got, []string{"a", "b", "c"}) {
		t.Fatalf("rf 3 over two racks: %v", got)
	}
	// A datacenter the ring does not have holds none.
	table = s.placeReplicas(parseReplication(map[string]string{"class": "NetworkTopologyStrategy", "dc9": "3"}))
	if len(table[0]) != 0 {
		t.Fatalf("absent datacenter: %v", addrs(table[0]))
	}
	if s.placeReplicas(parseReplication(map[string]string{"class": "LocalStrategy"})) != nil {
		t.Fatal("LocalStrategy places replicas")
	}
}

func TestShardOf(t *testing.T) {
	sh := &sharding{shards: 4, ignoreMSB: 12}
	if got := sh.shardOf(math.MinInt64); got != 0 {
		t.Fatalf("the least token: shard %d", got)
	}
	counts := make([]int, sh.shards)
	for i := range 4096 {
		tok := murmur3Token(binary.BigEndian.AppendUint32(nil, uint32(i)))
		s := sh.shardOf(tok)
		if s < 0 || s >= sh.shards {
			t.Fatalf("shard %d", s)
		}
		counts[s]++
	}
	for s, n := range counts {
		if n < 800 {
			t.Fatalf("shard %d owns %d of 4096 keys: %v", s, n, counts)
		}
	}
	for shards := 1; shards <= 7; shards++ {
		for shard := range shards {
			for try := range uint64(50) {
				p := shardPort(shard, shards, try*7919)
				if p < 49152 || p > 65535 || p%shards != shard {
					t.Fatalf("shardPort(%d, %d) = %d", shard, shards, p)
				}
			}
		}
	}
	got, sh2 := parseSharding(map[string][]string{
		"SCYLLA_SHARD": {"1"}, "SCYLLA_NR_SHARDS": {"2"}, "SCYLLA_SHARDING_IGNORE_MSB": {"12"},
		"SCYLLA_SHARDING_ALGORITHM": {"biased-token-round-robin"}, "SCYLLA_SHARD_AWARE_PORT": {"19042"},
	})
	if got != 1 || sh2 == nil || sh2.shards != 2 || sh2.port != 19042 {
		t.Fatalf("parseSharding: %d %+v", got, sh2)
	}
	if got, sh2 := parseSharding(map[string][]string{"SCYLLA_SHARDING_ALGORITHM": {"other"}}); got != -1 || sh2 != nil {
		t.Fatal("another algorithm is taken")
	}
}

func appendCQLBytes(b, v []byte) []byte {
	b = binary.BigEndian.AppendUint32(b, uint32(len(v)))
	return append(b, v...)
}

func tabletBytes(first, last int64, reps ...tabletReplica) []byte {
	var list []byte
	list = binary.BigEndian.AppendUint32(list, uint32(len(reps)))
	for _, r := range reps {
		var tup []byte
		tup = appendCQLBytes(tup, r.hostID[:])
		tup = appendCQLBytes(tup, binary.BigEndian.AppendUint32(nil, uint32(r.shard)))
		list = appendCQLBytes(list, tup)
	}
	var b []byte
	b = appendCQLBytes(b, binary.BigEndian.AppendUint64(nil, uint64(first)))
	b = appendCQLBytes(b, binary.BigEndian.AppendUint64(nil, uint64(last)))
	return appendCQLBytes(b, list)
}

func TestTablets(t *testing.T) {
	id := RandomUUID()
	tb, ok := parseTablet(tabletBytes(-100, 100, tabletReplica{id, 3}))
	if !ok || tb.first != -100 || tb.last != 100 || len(tb.replicas) != 1 || tb.replicas[0] != (tabletReplica{id, 3}) {
		t.Fatalf("parseTablet: %+v %v", tb, ok)
	}
	if _, ok := parseTablet([]byte{1, 2, 3}); ok {
		t.Fatal("garbage parsed")
	}
	var ts tablets
	ts.add("ks", "t", tb)
	ts.add("ks", "t", tablet{first: 100, last: 200})
	ts.add("ks", "t", tablet{first: -300, last: -100})
	for tok, want := range map[int64]int64{-100: -100, -99: 100, 100: 100, 101: 200, 200: 200} {
		got, ok := ts.find("ks", "t", tok)
		if !ok || got.last != want {
			t.Fatalf("token %d: %+v %v", tok, got, ok)
		}
	}
	if _, ok := ts.find("ks", "t", 201); ok {
		t.Fatal("found a token past every tablet")
	}
	if _, ok := ts.find("ks", "t", -300); ok {
		t.Fatal("found the first tablet's first token, which it does not hold")
	}
	// A split replaces the tablet it overlaps.
	ts.add("ks", "t", tablet{first: -100, last: 0})
	if got, _ := ts.find("ks", "t", -50); got.last != 0 {
		t.Fatalf("after a split: %+v", got)
	}
	if _, ok := ts.find("ks", "t", 50); ok {
		t.Fatal("the replaced tablet is still found")
	}
	ts.forget("ks", "t")
	if _, ok := ts.find("ks", "t", -50); ok {
		t.Fatal("forgotten table still found")
	}
}

func TestCompressBody(t *testing.T) {
	for _, body := range [][]byte{{1}, []byte("hello"), bytes.Repeat([]byte("abc"), 10000)} {
		z := compressBody(nil, body)
		got, err := decompressBody(z)
		if err != nil || !bytes.Equal(got, body) {
			t.Fatalf("round trip of %d bytes: %v", len(body), err)
		}
	}
	if _, err := decompressBody([]byte{0xff, 0xff, 0xff, 0xff, 0}); err == nil {
		t.Fatal("a claimed size past what the block can hold is taken")
	}
	if got, err := decompressBody(nil); err != nil || len(got) != 0 {
		t.Fatal("an empty body")
	}
}

// FuzzPayloads feeds the tablet payload and compressed bodies, both read
// off the network, arbitrary bytes.
func FuzzPayloads(f *testing.F) {
	f.Add(tabletBytes(-100, 100, tabletReplica{RandomUUID(), 1}))
	f.Add(compressBody(nil, bytes.Repeat([]byte("abc"), 100)))
	f.Fuzz(func(t *testing.T, b []byte) {
		if tb, ok := parseTablet(b); ok && tb.first >= tb.last {
			t.Fatal("an empty tablet")
		}
		if out, err := decompressBody(b); err == nil && len(b) > 0 && len(out) != int(binary.BigEndian.Uint32(b)) {
			t.Fatal("decompressed to another size than claimed")
		}
	})
}
