// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"errors"
	"net"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// Session is a connection to a cluster, safe for concurrent use. It finds
// the cluster's nodes from the contact points, keeps connections to each,
// follows nodes joining, leaving, going down and coming up, and sends each
// request to a replica of its partition when the statement says which.
type Session struct {
	config *Config

	mu       sync.RWMutex
	hosts    map[string]*host // by address
	ring     []ringEntry      // sorted by token
	keyspace string
	closed   bool

	control   atomic.Pointer[conn]
	next      atomic.Uint64
	murmur3   bool
	stop      chan struct{}
	refreshMu sync.Mutex
}

type ringEntry struct {
	token int64
	host  *host
}

// host is a node and its connections.
type host struct {
	addr     string
	dc, rack string
	hostID   UUID

	mu        sync.Mutex
	conns     []*conn
	dialing   bool
	downUntil time.Time
	backoff   time.Duration
}

// Connect opens a session from a connection string; see ParseConfig.
func Connect(ctx context.Context, connString string) (*Session, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	return ConnectConfig(ctx, config)
}

// ConnectConfig opens a session.
func ConnectConfig(ctx context.Context, config *Config) (*Session, error) {
	if len(config.Hosts) == 0 {
		return nil, errors.New("cassandra: no hosts configured")
	}
	s := &Session{config: config.withDefaults(), hosts: map[string]*host{}, stop: make(chan struct{})}
	s.keyspace = s.config.Keyspace
	for _, h := range s.config.Hosts {
		addr := s.config.address(h)
		s.hosts[addr] = &host{addr: addr}
	}
	if err := s.connectControl(ctx); err != nil {
		return nil, err
	}
	go s.watchControl()
	return s, nil
}

// connectControl opens the control connection to the first contact point
// that answers and reads the cluster's nodes through it.
func (s *Session) connectControl(ctx context.Context) error {
	var errs []error
	for _, h := range s.candidates(nil) {
		c, err := dial(ctx, h.addr, s.config, "")
		if err != nil {
			errs = append(errs, err)
			continue
		}
		c.onEvent = s.event
		if err := s.register(ctx, c); err != nil {
			c.close(err)
			errs = append(errs, err)
			continue
		}
		if err := s.refresh(ctx, c); err != nil {
			c.close(err)
			errs = append(errs, err)
			continue
		}
		if old := s.control.Swap(c); old != nil {
			old.close(nil)
		}
		return nil
	}
	if len(errs) == 0 {
		return ErrNoHosts
	}
	return errors.Join(errs...)
}

// watchControl reopens the control connection when it fails.
func (s *Session) watchControl() {
	backoff := time.Second
	for {
		c := s.control.Load()
		select {
		case <-s.stop:
			return
		case <-c.done:
		}
		for {
			ctx, cancel := context.WithTimeout(context.Background(), s.config.ConnectTimeout)
			err := s.connectControl(ctx)
			cancel()
			if err == nil {
				backoff = time.Second
				break
			}
			select {
			case <-s.stop:
				return
			case <-time.After(backoff):
			}
			backoff = min(2*backoff, time.Minute)
		}
	}
}

func (s *Session) register(ctx context.Context, c *conn) error {
	var w writer
	w.stringList([]string{"TOPOLOGY_CHANGE", "STATUS_CHANGE"})
	_, err := c.roundTrip(ctx, opRegister, w.b)
	return err
}

// event handles a pushed event: a node added, removed, up or down.
func (s *Session) event(f frame) {
	r := reader{b: f.body}
	kind := r.string()
	change := r.string()
	ip, port := r.inet()
	if r.err != nil {
		return
	}
	addr := s.config.address(ip.String())
	if s.config.DisableDiscovery {
		return
	}
	_ = port // the event names the node's native port, which the peers table also has
	switch {
	case kind == "STATUS_CHANGE" && change == "UP":
		s.mu.RLock()
		h := s.hosts[addr]
		s.mu.RUnlock()
		if h != nil {
			h.mu.Lock()
			h.downUntil, h.backoff = time.Time{}, 0
			h.mu.Unlock()
		}
	case kind == "STATUS_CHANGE" && change == "DOWN":
		// A node is reported down while it may still answer; requests find
		// out for themselves.
	default:
		go func() {
			// Let the node settle into the peers table first.
			time.Sleep(time.Second)
			ctx, cancel := context.WithTimeout(context.Background(), s.config.ConnectTimeout)
			defer cancel()
			if c := s.control.Load(); c != nil {
				_ = s.refresh(ctx, c)
			}
		}()
	}
}

// refresh reads the nodes and their tokens from system.local and
// system.peers.
func (s *Session) refresh(ctx context.Context, c *conn) error {
	s.refreshMu.Lock()
	defer s.refreshMu.Unlock()
	type node struct {
		addr     string
		dc, rack string
		hostID   UUID
		tokens   []string
	}
	var nodes []node
	local, err := s.queryOn(ctx, c, "SELECT data_center, rack, host_id, tokens, partitioner FROM system.local WHERE key = 'local'")
	if err != nil {
		return err
	}
	var partitioner string
	if len(local) > 0 {
		row := local[0]
		n := node{addr: c.addr}
		n.dc, _ = row["data_center"].(string)
		n.rack, _ = row["rack"].(string)
		n.hostID, _ = row["host_id"].(UUID)
		n.tokens = stringsOf(row["tokens"])
		partitioner, _ = row["partitioner"].(string)
		nodes = append(nodes, n)
	}
	if !s.config.DisableDiscovery {
		peers, err := s.queryOn(ctx, c, "SELECT peer, rpc_address, data_center, rack, host_id, tokens FROM system.peers")
		if err != nil {
			return err
		}
		for _, row := range peers {
			ip, _ := row["rpc_address"].(net.IP)
			if ip == nil || ip.IsUnspecified() {
				ip, _ = row["peer"].(net.IP)
			}
			if ip == nil {
				continue
			}
			n := node{addr: s.config.address(ip.String())}
			n.dc, _ = row["data_center"].(string)
			n.rack, _ = row["rack"].(string)
			n.hostID, _ = row["host_id"].(UUID)
			n.tokens = stringsOf(row["tokens"])
			nodes = append(nodes, n)
		}
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	seen := map[string]bool{}
	var ring []ringEntry
	for _, n := range nodes {
		h := s.hosts[n.addr]
		if h == nil {
			h = &host{addr: n.addr}
			s.hosts[n.addr] = h
		}
		h.dc, h.rack, h.hostID = n.dc, n.rack, n.hostID
		seen[n.addr] = true
		for _, t := range n.tokens {
			if v, err := strconv.ParseInt(t, 10, 64); err == nil {
				ring = append(ring, ringEntry{token: v, host: h})
			}
		}
	}
	if !s.config.DisableDiscovery {
		for addr, h := range s.hosts {
			if !seen[addr] {
				delete(s.hosts, addr)
				h.closeAll()
			}
		}
	}
	slices.SortFunc(ring, func(a, b ringEntry) int {
		switch {
		case a.token < b.token:
			return -1
		case a.token > b.token:
			return 1
		}
		return 0
	})
	s.ring = ring
	s.murmur3 = strings.HasSuffix(partitioner, "Murmur3Partitioner")
	return nil
}

func stringsOf(v any) []string {
	list, _ := v.([]any)
	out := make([]string, 0, len(list))
	for _, e := range list {
		if s, ok := e.(string); ok {
			out = append(out, s)
		}
	}
	return out
}

// queryOn runs an unprepared query on one connection, reading every row as
// a map; for the session's own queries of the system tables.
func (s *Session) queryOn(ctx context.Context, c *conn, cql string) ([]map[string]any, error) {
	var w writer
	w.longString(cql)
	w.short(uint16(One))
	w.byte(0)
	f, err := c.roundTrip(ctx, opQuery, w.b)
	if err != nil {
		return nil, err
	}
	res, err := parseResult(f)
	if err != nil {
		return nil, err
	}
	var out []map[string]any
	for res.next() {
		row := map[string]any{}
		for i, col := range res.meta.columns {
			v, err := decode(&col.Type, res.row[i])
			if err != nil {
				return nil, err
			}
			row[col.Name] = v
		}
		out = append(out, row)
	}
	return out, res.err
}

// candidates are the hosts to try for a request, in order: the replicas of
// its token if known, then the rest round-robin, local datacenter first,
// hosts marked down last.
func (s *Session) candidates(routingKey []byte) []*host {
	s.mu.RLock()
	all := make([]*host, 0, len(s.hosts))
	for _, h := range s.hosts {
		all = append(all, h)
	}
	var replicas []*host
	if routingKey != nil && s.murmur3 && !s.config.DisableTokenAware && len(s.ring) > 0 {
		token := murmur3Token(routingKey)
		i, _ := slices.BinarySearchFunc(s.ring, token, func(e ringEntry, t int64) int {
			switch {
			case e.token < t:
				return -1
			case e.token > t:
				return 1
			}
			return 0
		})
		for j := 0; j < len(s.ring) && len(replicas) < 3; j++ {
			h := s.ring[(i+j)%len(s.ring)].host
			if !slices.Contains(replicas, h) {
				replicas = append(replicas, h)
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
		if !slices.Contains(replicas, h) {
			r++
		}
		return r
	}
	if len(replicas) > 1 {
		k := int(n % uint64(len(replicas)))
		replicas = append(replicas[k:], replicas[:k]...)
	}
	ordered := append(replicas, all...)
	ordered = slices.CompactFunc(dedupe(ordered), func(a, b *host) bool { return a == b })
	slices.SortStableFunc(ordered, func(a, b *host) int { return rank(a) - rank(b) })
	return ordered
}

func dedupe(hosts []*host) []*host {
	seen := map[*host]bool{}
	out := hosts[:0:0]
	for _, h := range hosts {
		if !seen[h] {
			seen[h] = true
			out = append(out, h)
		}
	}
	return out
}

// conn returns a connection to h, dialling one if it has fewer than it
// should.
func (s *Session) conn(ctx context.Context, h *host) (*conn, error) {
	h.mu.Lock()
	live := h.conns[:0]
	for _, c := range h.conns {
		if !c.closed() {
			live = append(live, c)
		}
	}
	h.conns = live
	var best *conn
	for _, c := range h.conns {
		if best == nil || c.inFlight.Load() < best.inFlight.Load() {
			best = c
		}
	}
	need := len(h.conns) < s.config.ConnsPerHost && !h.dialing
	if need && best != nil && time.Now().Before(h.downUntil) {
		need = false
	}
	if need {
		h.dialing = true
	}
	h.mu.Unlock()
	if !need {
		if best == nil {
			return nil, &connError{addr: h.addr, err: errors.New("host is down")}
		}
		return best, nil
	}
	s.mu.RLock()
	keyspace := s.keyspace
	s.mu.RUnlock()
	dialOne := func(ctx context.Context) (*conn, error) {
		c, err := dial(ctx, h.addr, s.config, keyspace)
		h.mu.Lock()
		defer h.mu.Unlock()
		h.dialing = false
		if err != nil {
			h.backoff = min(max(2*h.backoff, time.Second), time.Minute)
			h.downUntil = time.Now().Add(h.backoff)
			return nil, err
		}
		h.backoff, h.downUntil = 0, time.Time{}
		h.conns = append(h.conns, c)
		return c, nil
	}
	if best != nil {
		// Fill the pool in the background; this request needs no wait.
		go func() {
			ctx, cancel := context.WithTimeout(context.Background(), s.config.ConnectTimeout)
			defer cancel()
			_, _ = dialOne(ctx)
		}()
		return best, nil
	}
	return dialOne(ctx)
}

func (h *host) closeAll() {
	h.mu.Lock()
	conns := h.conns
	h.conns = nil
	h.mu.Unlock()
	for _, c := range conns {
		c.close(nil)
	}
}

// markDown backs off from a host whose connection failed.
func (h *host) markDown() {
	h.mu.Lock()
	h.backoff = min(max(2*h.backoff, time.Second), time.Minute)
	h.downUntil = time.Now().Add(h.backoff)
	h.mu.Unlock()
}

// Close closes every connection.
func (s *Session) Close() error {
	s.mu.Lock()
	if s.closed {
		s.mu.Unlock()
		return nil
	}
	s.closed = true
	hosts := s.hosts
	s.mu.Unlock()
	close(s.stop)
	if c := s.control.Load(); c != nil {
		c.close(nil)
	}
	for _, h := range hosts {
		h.closeAll()
	}
	return nil
}

// Keyspace is the session's current keyspace.
func (s *Session) Keyspace() string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.keyspace
}

// Hosts are the addresses of the nodes the session knows.
func (s *Session) Hosts() []string {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]string, 0, len(s.hosts))
	for addr := range s.hosts {
		out = append(out, addr)
	}
	slices.Sort(out)
	return out
}
