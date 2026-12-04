// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"fmt"
	"math/rand/v2"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/internal/connpool"
	"github.com/gsoultan/caduceus/mongo/bson"
)

// TopologyKind is the shape of the deployment a Client is talking to.
type TopologyKind uint8

// The kinds of topology.
const (
	TopologyUnknown TopologyKind = iota
	TopologySingle
	TopologyReplicaSetNoPrimary
	TopologyReplicaSetWithPrimary
	TopologySharded
	TopologyLoadBalanced
)

func (k TopologyKind) String() string {
	return [...]string{"Unknown", "Single", "ReplicaSetNoPrimary", "ReplicaSetWithPrimary", "Sharded", "LoadBalanced"}[k]
}

// topology follows the deployment, as the Server Discovery and Monitoring
// spec says: one monitor per server, each hello updating what is known.
type topology struct {
	config *Config

	mu            sync.Mutex
	kind          TopologyKind
	setName       string
	maxSetVersion int64
	maxElectionID bson.ObjectID
	servers       map[string]*server
	changed       chan struct{}
	closed        bool
	err           error
	// sessionTimeout is the smallest logicalSessionTimeoutMinutes of the
	// data-bearing servers.
	sessionTimeout int64
}

type server struct {
	address    string
	topo       *topology
	desc       description
	pool       *connpool.Pool[*conn]
	generation atomic.Uint64
	stop       chan struct{}
	check      chan struct{}
	done       chan struct{}
}

func newTopology(config *Config) *topology {
	t := &topology{config: config, servers: map[string]*server{}, changed: make(chan struct{}), setName: config.ReplicaSet}
	switch {
	case config.LoadBalanced:
		t.kind = TopologyLoadBalanced
	case config.Direct:
		t.kind = TopologySingle
	case config.ReplicaSet != "":
		t.kind = TopologyReplicaSetNoPrimary
	}
	for _, h := range config.Hosts {
		t.addServer(normalizeHost(h))
	}
	return t
}

func normalizeHost(h string) string { return strings.ToLower(h) }

// addServer starts monitoring address; t.mu is held or t is not yet shared.
func (t *topology) addServer(address string) {
	if _, ok := t.servers[address]; ok || t.closed {
		return
	}
	s := &server{address: address, topo: t, desc: description{address: address}, stop: make(chan struct{}), check: make(chan struct{}, 1), done: make(chan struct{})}
	limits := connpool.Limits{
		MaxConns:        t.config.maxPool(),
		MinConns:        t.config.MinPoolSize,
		MaxConnIdleTime: t.config.MaxConnIdleTime,
		MaxConnLifetime: -1,
	}.WithDefaults()
	s.pool = connpool.New(connpool.Config[*conn]{
		Connect: func(ctx context.Context) (*conn, error) {
			gen := s.generation.Load()
			c, err := dial(ctx, address, t.config, false)
			if err != nil {
				return nil, err
			}
			c.generation = gen
			return c, nil
		},
		Recycle: func(c *conn) bool { return !c.closed.Load() && c.generation == s.generation.Load() },
		Limits:  limits,
	})
	t.servers[address] = s
	if t.kind == TopologyLoadBalanced {
		s.desc.kind = LoadBalancer
		close(s.done)
		return
	}
	go s.monitor()
}

func (t *topology) removeServer(address string) {
	s, ok := t.servers[address]
	if !ok {
		return
	}
	delete(t.servers, address)
	close(s.stop)
	go s.pool.Close()
}

// notify wakes everyone waiting for a change; t.mu is held.
func (t *topology) notify() {
	close(t.changed)
	t.changed = make(chan struct{})
}

func (t *topology) close() {
	t.mu.Lock()
	if t.closed {
		t.mu.Unlock()
		return
	}
	t.closed = true
	servers := make([]*server, 0, len(t.servers))
	for _, s := range t.servers {
		servers = append(servers, s)
		close(s.stop)
	}
	t.servers = map[string]*server{}
	t.notify()
	t.mu.Unlock()
	for _, s := range servers {
		<-s.done
		s.pool.Close()
	}
}

// monitor checks the server every heartbeat, or sooner when asked.
func (s *server) monitor() {
	defer close(s.done)
	var mc *conn
	defer func() {
		if mc != nil {
			_ = mc.close()
		}
	}()
	interval := s.topo.config.heartbeat()
	for {
		ctx, cancel := context.WithTimeout(context.Background(), s.topo.config.connectTimeout())
		go func() {
			select {
			case <-s.stop:
				cancel()
			case <-ctx.Done():
			}
		}()
		var desc description
		var err error
		if mc == nil || mc.closed.Load() {
			mc, err = dial(ctx, s.address, s.topo.config, true)
			if err == nil {
				desc = mc.desc
			}
		} else {
			start := time.Now()
			var r bson.Raw
			r, err = mc.command(ctx, bson.D{{Key: "hello", Value: int32(1)}, {Key: "$db", Value: "admin"}}, nil)
			if err == nil {
				desc = parseDescription(s.address, r, time.Since(start))
				desc.rtt = smoothRTT(s.currentRTT(), desc.rtt)
			}
		}
		cancel()
		if err != nil {
			if mc != nil {
				_ = mc.close()
				mc = nil
			}
			desc = description{address: s.address, err: err, updated: time.Now()}
		}
		s.topo.update(s, desc)
		select {
		case <-s.stop:
			return
		case <-time.After(interval):
		case <-s.check:
			// Wait out the minimum heartbeat so a flapping server is not hammered.
			select {
			case <-s.stop:
				return
			case <-time.After(500 * time.Millisecond):
			}
		}
	}
}

func (s *server) currentRTT() time.Duration {
	s.topo.mu.Lock()
	defer s.topo.mu.Unlock()
	return s.desc.rtt
}

func smoothRTT(old, sample time.Duration) time.Duration {
	if old == 0 {
		return sample
	}
	return time.Duration(0.2*float64(sample) + 0.8*float64(old))
}

func (s *server) requestCheck() {
	select {
	case s.check <- struct{}{}:
	default:
	}
}

// markUnknown is an application error that says the server is not what it
// was: a network error or "not primary". The pool is cleared.
func (t *topology) markUnknown(s *server, err error) {
	s.generation.Add(1)
	if t.kind == TopologyLoadBalanced {
		return
	}
	t.update(s, description{address: s.address, err: err, updated: time.Now()})
	s.requestCheck()
}

// update applies a new description of s, as SDAM's state machine says.
func (t *topology) update(s *server, d description) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.closed || t.servers[s.address] != s {
		return
	}
	if d.err != nil && s.desc.kind != Unknown {
		s.generation.Add(1)
	}
	s.desc = d
	defer t.notify()
	defer t.recomputeSessions()
	if t.kind == TopologySingle {
		if t.config.ReplicaSet != "" && d.setName != t.config.ReplicaSet && d.kind != Unknown {
			s.desc = description{address: s.address, err: fmt.Errorf("mongo: %s is in replica set %q, not %q", s.address, d.setName, t.config.ReplicaSet), updated: time.Now()}
		}
		return
	}
	switch d.kind {
	case Unknown, RSGhost:
		if t.kind == TopologyReplicaSetWithPrimary {
			t.checkPrimary()
		}
		return
	case Standalone:
		if t.kind == TopologyUnknown && len(t.config.Hosts) == 1 {
			t.kind = TopologySingle
			return
		}
		t.removeServer(s.address)
		if t.kind == TopologyReplicaSetWithPrimary {
			t.checkPrimary()
		}
		return
	case Mongos:
		if t.kind == TopologyUnknown {
			t.kind = TopologySharded
		}
		if t.kind != TopologySharded {
			t.removeServer(s.address)
		}
		return
	}
	// A replica set member.
	if t.kind == TopologySharded {
		t.removeServer(s.address)
		return
	}
	if t.setName == "" {
		t.setName = d.setName
	} else if t.setName != d.setName {
		t.removeServer(s.address)
		if t.kind == TopologyReplicaSetWithPrimary {
			t.checkPrimary()
		}
		return
	}
	if t.kind == TopologyUnknown {
		t.kind = TopologyReplicaSetNoPrimary
	}
	if d.me != "" && normalizeHost(d.me) != s.address && d.kind != RSPrimary {
		t.removeServer(s.address)
		t.checkPrimary()
		return
	}
	if d.kind == RSPrimary {
		if d.setVersion != 0 && !d.electionID.IsZero() {
			if t.maxSetVersion > d.setVersion || t.maxSetVersion == d.setVersion && strings.Compare(t.maxElectionID.Hex(), d.electionID.Hex()) > 0 {
				// A stale primary.
				s.desc = description{address: s.address, err: errors.New("stale primary"), updated: time.Now()}
				t.checkPrimary()
				return
			}
			t.maxElectionID = d.electionID
		}
		if d.setVersion > t.maxSetVersion {
			t.maxSetVersion = d.setVersion
		}
		for addr, other := range t.servers {
			if addr != s.address && other.desc.kind == RSPrimary {
				other.desc = description{address: addr, updated: time.Now()}
				other.generation.Add(1)
				other.requestCheck()
			}
		}
		known := map[string]bool{}
		for _, h := range d.hosts {
			h = normalizeHost(h)
			known[h] = true
			t.addServer(h)
		}
		for addr := range t.servers {
			if !known[addr] {
				t.removeServer(addr)
			}
		}
	} else {
		for _, h := range d.hosts {
			t.addServer(normalizeHost(h))
		}
		if d.primary != "" {
			if p, ok := t.servers[normalizeHost(d.primary)]; ok && p.desc.kind == Unknown {
				p.requestCheck()
			}
		}
	}
	t.checkPrimary()
}

func (t *topology) checkPrimary() {
	if t.kind != TopologyReplicaSetNoPrimary && t.kind != TopologyReplicaSetWithPrimary {
		return
	}
	for _, s := range t.servers {
		if s.desc.kind == RSPrimary {
			t.kind = TopologyReplicaSetWithPrimary
			return
		}
	}
	t.kind = TopologyReplicaSetNoPrimary
}

func (t *topology) recomputeSessions() {
	var min int64 = -1
	for _, s := range t.servers {
		if !s.desc.dataBearing() {
			continue
		}
		if s.desc.sessionTimeout == 0 {
			min = 0
			break
		}
		if min < 0 || s.desc.sessionTimeout < min {
			min = s.desc.sessionTimeout
		}
	}
	if t.kind == TopologyLoadBalanced {
		min = 30
	}
	t.sessionTimeout = max(min, 0)
}

// selectServer waits for a server fitting rp, for a write when write.
func (t *topology) selectServer(ctx context.Context, rp ReadPreference, write bool) (*server, error) {
	deadline := time.Now().Add(t.config.selectionTimeout())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	timer := time.NewTimer(time.Until(deadline))
	defer timer.Stop()
	for {
		t.mu.Lock()
		if t.closed {
			t.mu.Unlock()
			return nil, ErrClientDisconnected
		}
		candidates := t.suitable(rp, write)
		changed := t.changed
		var lastErr error
		if len(candidates) == 0 {
			for _, s := range t.servers {
				if s.desc.err != nil {
					lastErr = s.desc.err
				}
			}
			for _, s := range t.servers {
				s.requestCheck()
			}
		}
		t.mu.Unlock()
		if len(candidates) > 0 {
			return candidates[rand.IntN(len(candidates))], nil
		}
		select {
		case <-changed:
		case <-ctx.Done():
			return nil, ctx.Err()
		case <-timer.C:
			if lastErr != nil {
				return nil, fmt.Errorf("%w (%s, read preference %s): last error: %w", ErrNoServer, t.kind, rp.Mode, lastErr)
			}
			return nil, fmt.Errorf("%w (%s, read preference %s)", ErrNoServer, t.kind, rp.Mode)
		}
	}
}

// suitable is the servers within the latency window that fit; t.mu is held.
func (t *topology) suitable(rp ReadPreference, write bool) []*server {
	var out []*server
	switch t.kind {
	case TopologyUnknown:
		return nil
	case TopologySingle, TopologyLoadBalanced:
		for _, s := range t.servers {
			if s.desc.kind != Unknown || t.kind == TopologyLoadBalanced {
				out = append(out, s)
			}
		}
		return out
	case TopologySharded:
		for _, s := range t.servers {
			if s.desc.kind == Mongos {
				out = append(out, s)
			}
		}
		return t.window(out)
	}
	var primary *server
	var secondaries []*server
	for _, s := range t.servers {
		switch s.desc.kind {
		case RSPrimary:
			primary = s
		case RSSecondary:
			secondaries = append(secondaries, s)
		}
	}
	if write || rp.Mode == Primary {
		if primary != nil {
			return []*server{primary}
		}
		return nil
	}
	secondaries = t.fresh(secondaries, primary, rp.MaxStaleness)
	secondaries = byTags(secondaries, rp.TagSets)
	switch rp.Mode {
	case PrimaryPreferred:
		if primary != nil {
			return []*server{primary}
		}
		return t.window(secondaries)
	case Secondary:
		return t.window(secondaries)
	case SecondaryPreferred:
		if len(secondaries) > 0 {
			return t.window(secondaries)
		}
		if primary != nil {
			return []*server{primary}
		}
		return nil
	case Nearest:
		all := secondaries
		if primary != nil && len(byTags([]*server{primary}, rp.TagSets)) == 1 {
			all = append(all, primary)
		}
		return t.window(all)
	}
	return nil
}

func (t *topology) fresh(secondaries []*server, primary *server, maxStale time.Duration) []*server {
	if maxStale <= 0 {
		return secondaries
	}
	hb := t.config.heartbeat()
	var out []*server
	for _, s := range secondaries {
		var stale time.Duration
		if primary != nil {
			stale = s.desc.updated.Sub(s.desc.lastWrite) - primary.desc.updated.Sub(primary.desc.lastWrite) + hb
		} else {
			newest := s.desc.lastWrite
			for _, o := range secondaries {
				if o.desc.lastWrite.After(newest) {
					newest = o.desc.lastWrite
				}
			}
			stale = newest.Sub(s.desc.lastWrite) + hb
		}
		if stale <= maxStale {
			out = append(out, s)
		}
	}
	return out
}

func byTags(servers []*server, sets []map[string]string) []*server {
	if len(sets) == 0 {
		return servers
	}
	for _, set := range sets {
		var out []*server
		for _, s := range servers {
			ok := true
			for k, v := range set {
				if s.desc.tags[k] != v {
					ok = false
					break
				}
			}
			if ok {
				out = append(out, s)
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}

func (t *topology) window(servers []*server) []*server {
	if len(servers) == 0 {
		return nil
	}
	fastest := slices.MinFunc(servers, func(a, b *server) int { return int(a.desc.rtt - b.desc.rtt) }).desc.rtt
	var out []*server
	for _, s := range servers {
		if s.desc.rtt <= fastest+t.config.localThreshold() {
			out = append(out, s)
		}
	}
	return out
}

// Kind returns the deployment's current shape.
func (t *topology) Kind() TopologyKind {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.kind
}

// sessions reports whether the deployment supports sessions, and retryable
// writes and transactions, which a standalone server does not.
func (t *topology) sessions() (supported, retryableWrites bool) {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.sessionTimeout == 0 {
		return false, false
	}
	for _, s := range t.servers {
		if s.desc.kind == Standalone {
			return true, false
		}
	}
	return true, true
}
