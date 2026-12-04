// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"encoding/binary"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// route is what a request says of where it should go: the partition its
// arguments name, and the table.
type route struct {
	key             []byte // the partition key as the partitioner hashes it
	keyspace, table string
	lwt             bool // a lightweight transaction, sent to its replicas in the same order every time
}

// target is a host to try and the shard there to try it on, -1 for any.
type target struct {
	h        *host
	shard    int
	token    int64
	hasToken bool
}

// routeOf is a prepared statement's route with its arguments bound.
func routeOf(p *prepared, values [][]byte) *route {
	key := routingKey(p, values)
	if key == nil {
		return nil
	}
	return &route{key: key, keyspace: p.keyspace, table: p.table, lwt: p.lwt}
}

// statements are the session's prepared statements' metadata, the same on
// every node, so that a statement prepared once is routed from its first
// run on.
type statements struct {
	mu sync.Mutex
	m  map[string]*prepared
}

// maxStatements bounds the metadata kept; past it, it is forgotten and
// learnt again.
const maxStatements = 4096

func (st *statements) get(keyspace, cql string) *prepared {
	st.mu.Lock()
	defer st.mu.Unlock()
	return st.m[keyspace+"\x00"+cql]
}

func (st *statements) put(keyspace, cql string, p *prepared) {
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.m == nil || len(st.m) >= maxStatements {
		st.m = map[string]*prepared{}
	}
	st.m[keyspace+"\x00"+cql] = p
}

// prepare prepares cql on c and remembers its metadata for the session.
func (s *Session) prepare(ctx context.Context, c *conn, cql string) (*prepared, error) {
	p, err := c.prepare(ctx, cql)
	if err == nil {
		s.stmts.put(c.currentKeyspace(), cql, p)
	}
	return p, err
}

// routeFor binds args to the statement's metadata, if the session has it,
// for its route.
func (s *Session) routeFor(cql string, args []any) *route {
	if len(args) == 0 || s.config.DisableTokenAware {
		return nil
	}
	p := s.stmts.get(s.Keyspace(), cql)
	if p == nil {
		return nil
	}
	values, err := bind(p, args)
	if err != nil {
		return nil
	}
	return routeOf(p, values)
}

// replication is how a keyspace places its replicas.
type replication struct {
	class string
	rf    int            // SimpleStrategy
	dcs   map[string]int // NetworkTopologyStrategy
}

func parseReplication(m map[string]string) replication {
	r := replication{class: m["class"]}
	if i := strings.LastIndexByte(r.class, '.'); i >= 0 {
		r.class = r.class[i+1:]
	}
	switch r.class {
	case "SimpleStrategy":
		r.rf, _ = strconv.Atoi(strings.TrimSpace(m["replication_factor"]))
	case "NetworkTopologyStrategy":
		r.dcs = map[string]int{}
		for k, v := range m {
			if k == "class" {
				continue
			}
			// A factor may read "3/1", transient replicas after the slash.
			full, _, _ := strings.Cut(v, "/")
			if n, err := strconv.Atoi(strings.TrimSpace(full)); err == nil && n > 0 {
				r.dcs[k] = n
			}
		}
	}
	return r
}

// ringReplicas are the replicas of the token at each position of the
// ring, by the keyspace's replication, computed the first time the
// keyspace is routed and kept until the ring or the keyspace changes.
func (s *Session) ringReplicas(keyspace string, i int) []*host {
	s.replicaMu.Lock()
	defer s.replicaMu.Unlock()
	table, ok := s.replicaCache[keyspace]
	if !ok {
		table = s.placeReplicas(s.replication[keyspace])
		if s.replicaCache == nil {
			s.replicaCache = map[string][][]*host{}
		}
		s.replicaCache[keyspace] = table
	}
	if table == nil {
		return nil
	}
	return table[i]
}

// placeReplicas computes, as Cassandra does, the replicas of each range of
// the ring; nil for a strategy that places none by token.
func (s *Session) placeReplicas(r replication) [][]*host {
	ring := s.ring
	if len(ring) == 0 {
		return nil
	}
	out := make([][]*host, len(ring))
	switch r.class {
	case "SimpleStrategy":
		if r.rf < 1 {
			return nil
		}
		for i := range ring {
			var reps []*host
			for j := 0; j < len(ring) && len(reps) < r.rf; j++ {
				if h := ring[(i+j)%len(ring)].host; !slices.Contains(reps, h) {
					reps = append(reps, h)
				}
			}
			out[i] = reps
		}
	case "NetworkTopologyStrategy":
		if len(r.dcs) == 0 {
			return nil
		}
		// The nodes and racks of each datacenter, which bound how many
		// replicas it can hold and how many may share a rack.
		nodes := map[string]map[*host]bool{}
		racks := map[string]map[string]bool{}
		for _, e := range ring {
			dc := e.host.dc
			if nodes[dc] == nil {
				nodes[dc], racks[dc] = map[*host]bool{}, map[string]bool{}
			}
			nodes[dc][e.host] = true
			racks[dc][e.host.rack] = true
		}
		type dcState struct {
			left, repeats int
			racks         map[string]bool
		}
		for i := range ring {
			state := map[string]*dcState{}
			pending := 0
			for dc, rf := range r.dcs {
				rf = min(rf, len(nodes[dc]))
				if rf == 0 {
					continue
				}
				state[dc] = &dcState{left: rf, repeats: rf - min(len(racks[dc]), rf), racks: map[string]bool{}}
				pending += rf
			}
			var reps []*host
			for j := 0; j < len(ring) && pending > 0; j++ {
				h := ring[(i+j)%len(ring)].host
				st := state[h.dc]
				if st == nil || st.left == 0 || slices.Contains(reps, h) {
					continue
				}
				if !st.racks[h.rack] {
					st.racks[h.rack] = true
				} else if st.repeats > 0 {
					st.repeats--
				} else {
					continue
				}
				st.left--
				pending--
				reps = append(reps, h)
			}
			out[i] = reps
		}
	case "EverywhereStrategy":
		var all []*host
		for _, e := range ring {
			if !slices.Contains(all, e.host) {
				all = append(all, e.host)
			}
		}
		for i := range ring {
			out[i] = all
		}
	default:
		return nil
	}
	return out
}

// tablet is a range of tokens of a ScyllaDB table using tablets, after
// first and up to last, and the replicas, with their shards, that hold it.
type tablet struct {
	first, last int64
	replicas    []tabletReplica
}

type tabletReplica struct {
	hostID UUID
	shard  int
}

// tabletPayload is the custom payload ScyllaDB answers a request sent to a
// node that holds none of its tablet with.
const tabletPayload = "tablets-routing-v1"

// parseTablet reads the payload: a tuple of the first and last tokens and a
// list of tuples of a host ID and a shard.
func parseTablet(b []byte) (tablet, bool) {
	var t tablet
	r := reader{b: b}
	first, last, list := r.bytes(), r.bytes(), r.bytes()
	if r.err != nil || len(first) != 8 || len(last) != 8 {
		return t, false
	}
	t.first = int64(binary.BigEndian.Uint64(first))
	t.last = int64(binary.BigEndian.Uint64(last))
	lr := reader{b: list}
	n := int(lr.int())
	if lr.err != nil || n < 0 || n > len(list)/4 {
		return t, false
	}
	for range n {
		tr := reader{b: lr.bytes()}
		id, shard := tr.bytes(), tr.bytes()
		if lr.err != nil || tr.err != nil || len(id) != 16 || len(shard) != 4 {
			return t, false
		}
		t.replicas = append(t.replicas, tabletReplica{hostID: UUID(id), shard: int(int32(binary.BigEndian.Uint32(shard)))})
	}
	return t, t.first < t.last
}

// tablets are the tablets learnt of each table, by keyspace and table,
// each list sorted and none overlapping.
type tablets struct {
	mu sync.RWMutex
	m  map[string][]tablet
}

func tableKey(keyspace, table string) string { return keyspace + "\x00" + table }

// find returns the tablet holding token.
func (ts *tablets) find(keyspace, table string, token int64) (tablet, bool) {
	ts.mu.RLock()
	defer ts.mu.RUnlock()
	list := ts.m[tableKey(keyspace, table)]
	i, _ := slices.BinarySearchFunc(list, token, func(t tablet, tok int64) int {
		if t.last < tok {
			return -1
		}
		return 1
	})
	if i < len(list) && list[i].first < token && token <= list[i].last {
		return list[i], true
	}
	return tablet{}, false
}

// add records a tablet, replacing those it overlaps, which have moved or
// split.
func (ts *tablets) add(keyspace, table string, t tablet) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	if ts.m == nil {
		ts.m = map[string][]tablet{}
	}
	k := tableKey(keyspace, table)
	list := slices.DeleteFunc(ts.m[k], func(o tablet) bool { return o.first < t.last && t.first < o.last })
	i, _ := slices.BinarySearchFunc(list, t.last, func(o tablet, last int64) int {
		if o.last < last {
			return -1
		}
		return 1
	})
	ts.m[k] = slices.Insert(list, i, t)
}

// forget drops what is known of a keyspace's tables, or of one table.
func (ts *tablets) forget(keyspace, table string) {
	ts.mu.Lock()
	defer ts.mu.Unlock()
	for k := range ts.m {
		ks, tb, _ := strings.Cut(k, "\x00")
		if ks == keyspace && (table == "" || tb == table) {
			delete(ts.m, k)
		}
	}
}

// learnTablet records the tablet a response's payload names.
func (s *Session) learnTablet(rt *route, payload map[string][]byte) {
	b, ok := payload[tabletPayload]
	if !ok || rt == nil || rt.table == "" {
		return
	}
	if t, ok := parseTablet(b); ok {
		s.tablets.add(rt.keyspace, rt.table, t)
	}
}

// candidates are the hosts to try for a request, in order: the replicas of
// its partition if known, then the rest round-robin, local datacenter
// first, hosts marked down last. A replica comes with the shard that owns
// the partition.
func (s *Session) candidates(rt *route) []target {
	s.mu.RLock()
	all := make([]*host, 0, len(s.hosts))
	for _, h := range s.hosts {
		all = append(all, h)
	}
	var replicas []target
	if rt != nil && rt.key != nil && s.murmur3 && !s.config.DisableTokenAware && len(s.ring) > 0 {
		token := murmur3Token(rt.key)
		if t, ok := s.tablets.find(rt.keyspace, rt.table, token); ok {
			for _, r := range t.replicas {
				if h := s.byID[r.hostID]; h != nil {
					replicas = append(replicas, target{h: h, shard: r.shard, token: token, hasToken: true})
				}
			}
		}
		if len(replicas) == 0 {
			i, _ := slices.BinarySearchFunc(s.ring, token, func(e ringEntry, t int64) int {
				switch {
				case e.token < t:
					return -1
				case e.token > t:
					return 1
				}
				return 0
			})
			i %= len(s.ring)
			reps := s.ringReplicas(rt.keyspace, i)
			if reps == nil {
				// A strategy the driver cannot place: the node that owns
				// the token is a replica at least.
				reps = []*host{s.ring[i].host}
			}
			for _, h := range reps {
				replicas = append(replicas, target{h: h, shard: -1, token: token, hasToken: true})
			}
		}
	}
	s.mu.RUnlock()
	slices.SortFunc(all, func(a, b *host) int { return strings.Compare(a.addr, b.addr) })
	n := s.next.Add(1)
	if len(all) > 0 {
		k := int(n % uint64(len(all)))
		all = append(all[k:], all[:k]...)
	}
	now := time.Now()
	local := s.config.LocalDC
	isReplica := func(h *host) bool {
		return slices.ContainsFunc(replicas, func(t target) bool { return t.h == h })
	}
	rank := func(h *host) int {
		r := 0
		h.mu.Lock()
		if now.Before(h.downUntil) {
			r += 4
		}
		h.mu.Unlock()
		if local != "" && h.dc != "" && h.dc != local {
			r += 2
		}
		if !isReplica(h) {
			r++
		}
		return r
	}
	// Spread requests over the replicas, but for a lightweight transaction,
	// whose replicas would contend over Paxos if each coordinated some.
	if len(replicas) > 1 && (rt == nil || !rt.lwt) {
		k := int(n % uint64(len(replicas)))
		replicas = append(replicas[k:], replicas[:k]...)
	}
	ordered := replicas
	for _, h := range all {
		if !isReplica(h) {
			ordered = append(ordered, target{h: h, shard: -1})
		}
	}
	slices.SortStableFunc(ordered, func(a, b target) int { return rank(a.h) - rank(b.h) })
	return ordered
}
