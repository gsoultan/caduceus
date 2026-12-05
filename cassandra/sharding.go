// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"math/bits"
	"strconv"
)

// sharding is how a ScyllaDB node splits its tokens among its shards, one
// per CPU, as its OPTIONS answer says. A request sent on the connection of
// the shard that owns its token is served without a hop between shards.
type sharding struct {
	shards    int
	ignoreMSB uint
	// port and portTLS are the shard-aware ports, 0 if none: a connection
	// to one is served by the shard its source port names, the port modulo
	// the number of shards.
	port, portTLS int
}

// parseSharding reads the shard a connection landed on and the node's
// sharding from the SUPPORTED options; -1 and nil if the node is not
// ScyllaDB, or splits its tokens some other way.
func parseSharding(supported map[string][]string) (int, *sharding) {
	if first(supported["SCYLLA_SHARDING_ALGORITHM"]) != "biased-token-round-robin" {
		return -1, nil
	}
	shard, err1 := strconv.Atoi(first(supported["SCYLLA_SHARD"]))
	shards, err2 := strconv.Atoi(first(supported["SCYLLA_NR_SHARDS"]))
	msb, err3 := strconv.Atoi(first(supported["SCYLLA_SHARDING_IGNORE_MSB"]))
	if err1 != nil || err2 != nil || err3 != nil || shards < 1 || shards > 1<<16 || shard < 0 || shard >= shards || msb < 0 || msb > 63 {
		return -1, nil
	}
	sh := &sharding{shards: shards, ignoreMSB: uint(msb)}
	sh.port, _ = strconv.Atoi(first(supported["SCYLLA_SHARD_AWARE_PORT"]))
	sh.portTLS, _ = strconv.Atoi(first(supported["SCYLLA_SHARD_AWARE_PORT_SSL"]))
	return shard, sh
}

// shardOf is the shard that owns a token: the token biased to start at 0,
// its top bits dropped, scaled to the number of shards.
func (sh *sharding) shardOf(token int64) int {
	z := uint64(token) + 1<<63
	z <<= sh.ignoreMSB
	hi, _ := bits.Mul64(z, uint64(sh.shards))
	return int(hi)
}

// sameAs reports whether two nodes' answers describe the same sharding.
func (sh *sharding) sameAs(o *sharding) bool {
	return o != nil && *sh == *o
}

// shardPort picks a local port the shard-aware port maps to shard, from the
// ephemeral range, starting at a different one each try.
func shardPort(shard, shards int, try uint64) int {
	const low, high = 49152, 65535
	span := (high - low + 1) / shards
	base := low + (shards-low%shards)%shards // the first port that is 0 modulo shards
	k := int(try % uint64(max(span-1, 1)))
	return base + k*shards + shard
}

func first(s []string) string {
	if len(s) == 0 {
		return ""
	}
	return s[0]
}
