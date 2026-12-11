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
	"syscall"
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

	byID        map[UUID]*host
	replication map[string]replication // by keyspace

	control atomic.Pointer[conn]
	next    atomic.Uint64
	murmur3 bool
	stop    chan struct{}
	// life ends when the session closes, and with it every dial and reload
	// running in the background.
	life      context.Context
	end       context.CancelFunc
	refreshMu sync.Mutex

	// queuedMu guards queued, the reloads events asked for that are
	// waiting or running, each true if an event asked for another pass.
	queuedMu sync.Mutex
	queued   map[string]bool

	replicaMu    sync.Mutex
	replicaCache map[string][][]*host // by keyspace, the replicas at each ring position

	stmts   statements
	tablets tablets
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
	removed   bool // closed, and to be given no more connections

	// sharding is the ScyllaDB node's, learnt from its first connection;
	// nil if it is not ScyllaDB or the session is not shard aware.
	sharding    *sharding
	noShardPort bool // the shard-aware port did not answer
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
	s.life, s.end = context.WithCancel(context.Background())
	s.keyspace = s.config.Keyspace
	for _, h := range s.config.Hosts {
		addr := s.config.address(h)
		s.hosts[addr] = &host{addr: addr}
	}
	if err := s.connectControl(ctx); err != nil {
		s.end()
		return nil, err
	}
	go s.watchControl()
	return s, nil
}

// connectControl opens the control connection to the first contact point
// that answers and reads the cluster's nodes through it.
func (s *Session) connectControl(ctx context.Context) error {
	var errs []error
	for _, t := range s.candidates(nil) {
		h := t.h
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
		// Close may have run while this connection was being opened, after
		// it closed the control connection it found: this one is then
		// nobody's to close.
		if s.isClosed() {
			if s.control.CompareAndSwap(c, nil) {
				c.close(nil)
			}
			return &connError{addr: h.addr, err: ErrClosed}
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
		if c == nil { // closed
			return
		}
		select {
		case <-s.stop:
			return
		case <-c.done:
		}
		for {
			ctx, cancel := context.WithTimeout(s.lifetime(), s.config.ConnectTimeout)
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
	w.stringList([]string{"TOPOLOGY_CHANGE", "STATUS_CHANGE", "SCHEMA_CHANGE"})
	_, err := c.roundTrip(ctx, opRegister, w.b)
	return err
}

// event handles a pushed event: a node added, removed, up or down.
func (s *Session) event(f frame) {
	r := reader{b: f.body}
	kind := r.string()
	change := r.string()
	if kind == "SCHEMA_CHANGE" {
		s.schemaChanged(change, &r)
		return
	}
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
		s.queue("", func() {
			// Let the node settle into the peers table first.
			time.Sleep(time.Second)
		}, func(ctx context.Context, c *conn) { _ = s.refresh(ctx, c) })
	}
}

// queue runs reload on the control connection in the background, after
// settle. A key has one goroutine at a time: an event while its reload
// waits or runs asks it for one more pass, rather than for a goroutine of
// its own, which a node, or anything in its place, could ask for faster than
// they finish.
func (s *Session) queue(key string, settle func(), reload func(context.Context, *conn)) {
	s.queuedMu.Lock()
	defer s.queuedMu.Unlock()
	if _, ok := s.queued[key]; ok {
		s.queued[key] = true
		return
	}
	if s.queued == nil {
		s.queued = map[string]bool{}
	}
	s.queued[key] = false
	go func() {
		for {
			settle()
			// The pass about to run covers every event until now.
			s.queuedMu.Lock()
			s.queued[key] = false
			s.queuedMu.Unlock()
			ctx, cancel := context.WithTimeout(s.lifetime(), s.config.ConnectTimeout)
			if c := s.control.Load(); c != nil {
				reload(ctx, c)
			}
			cancel()
			s.queuedMu.Lock()
			if !s.queued[key] {
				delete(s.queued, key)
				s.queuedMu.Unlock()
				return
			}
			s.queuedMu.Unlock()
		}
	}()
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
	keyspaces, err := s.queryOn(ctx, c, "SELECT keyspace_name, replication FROM system_schema.keyspaces")
	if err != nil {
		return err
	}
	replications := make(map[string]replication, len(keyspaces))
	for _, row := range keyspaces {
		name, _ := row["keyspace_name"].(string)
		replications[name] = parseReplication(stringMap(row["replication"]))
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
	byID := map[UUID]*host{}
	var ring []ringEntry
	for _, n := range nodes {
		h := s.hosts[n.addr]
		if h == nil {
			h = &host{addr: n.addr}
			s.hosts[n.addr] = h
		}
		h.dc, h.rack, h.hostID = n.dc, n.rack, n.hostID
		seen[n.addr] = true
		byID[n.hostID] = h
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
	s.byID = byID
	s.replication = replications
	s.murmur3 = strings.HasSuffix(partitioner, "Murmur3Partitioner")
	s.replicaMu.Lock()
	s.replicaCache = nil
	s.replicaMu.Unlock()
	return nil
}

// schemaChanged follows a schema change event: a keyspace's replication
// read again, the tablets of a table dropped or altered forgotten.
func (s *Session) schemaChanged(change string, r *reader) {
	target := r.string()
	keyspace := r.string()
	var table string
	if target == "TABLE" {
		table = r.string()
	}
	if r.err != nil {
		return
	}
	switch target {
	case "KEYSPACE":
		s.tablets.forget(keyspace, "")
		dropped := change == "DROPPED"
		s.queue("keyspace\x00"+change+"\x00"+keyspace, func() {}, func(ctx context.Context, c *conn) {
			_ = s.reloadKeyspace(ctx, c, keyspace, dropped)
		})
	case "TABLE":
		if change != "CREATED" {
			s.tablets.forget(keyspace, table)
		}
	}
}

// reloadKeyspace reads one keyspace's replication again.
func (s *Session) reloadKeyspace(ctx context.Context, c *conn, keyspace string, dropped bool) error {
	var r replication
	if !dropped {
		rows, err := s.queryOn(ctx, c, "SELECT replication FROM system_schema.keyspaces WHERE keyspace_name = "+quoteLiteral(keyspace))
		if err != nil {
			return err
		}
		if len(rows) == 0 {
			dropped = true
		} else {
			r = parseReplication(stringMap(rows[0]["replication"]))
		}
	}
	s.mu.Lock()
	if s.replication == nil {
		s.replication = map[string]replication{}
	}
	if dropped {
		delete(s.replication, keyspace)
	} else {
		s.replication[keyspace] = r
	}
	s.mu.Unlock()
	s.replicaMu.Lock()
	delete(s.replicaCache, keyspace)
	s.replicaMu.Unlock()
	return nil
}

func stringMap(v any) map[string]string {
	out := map[string]string{}
	switch m := v.(type) {
	case map[string]string:
		return m
	case map[any]any:
		for k, v := range m {
			ks, _ := k.(string)
			vs, _ := v.(string)
			out[ks] = vs
		}
	}
	return out
}

// quoteLiteral quotes a CQL string literal.
func quoteLiteral(s string) string {
	return "'" + strings.ReplaceAll(s, "'", "''") + "'"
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

// conn returns a connection to h, on the shard given if h is a ScyllaDB
// node and has one there, dialling another if it has fewer than it should.
func (s *Session) conn(ctx context.Context, t target) (*conn, error) {
	h := t.h
	h.mu.Lock()
	live := h.conns[:0]
	for _, c := range h.conns {
		if !c.closed() {
			live = append(live, c)
		}
	}
	clear(h.conns[len(live):])
	h.conns = live
	shard := t.shard
	if shard < 0 && t.hasToken && h.sharding != nil {
		shard = h.sharding.shardOf(t.token)
	}
	var best, exact *conn
	for _, c := range h.conns {
		if best == nil || c.inFlight.Load() < best.inFlight.Load() {
			best = c
		}
		if shard >= 0 && c.shard == shard && (exact == nil || c.inFlight.Load() < exact.inFlight.Load()) {
			exact = c
		}
	}
	var need bool
	if h.sharding != nil {
		need = h.missingShard() >= 0
	} else {
		need = len(h.conns) < s.config.ConnsPerHost
	}
	need = need && !h.dialing && !h.removed
	if need && best != nil && time.Now().Before(h.downUntil) {
		need = false
	}
	if need {
		h.dialing = true
	}
	h.mu.Unlock()
	if exact != nil {
		best = exact
	}
	if !need {
		if best == nil {
			return nil, &connError{addr: h.addr, err: errors.New("host is down")}
		}
		return best, nil
	}
	if best != nil {
		// Fill the pool in the background; this request needs no wait.
		go s.fill(h)
		return best, nil
	}
	c, err := s.dialHost(ctx, h)
	if err == nil && h.sharding != nil {
		h.mu.Lock()
		more := h.missingShard() >= 0 && !h.dialing
		h.dialing = h.dialing || more
		h.mu.Unlock()
		if more {
			go s.fill(h)
		}
	}
	return c, err
}

// dialHost dials one connection to h and adds it to its pool, learning the
// node's sharding from it. It ends the dialing that the caller began.
func (s *Session) dialHost(ctx context.Context, h *host) (*conn, error) {
	c, err := dial(ctx, h.addr, s.config, s.Keyspace())
	h.mu.Lock()
	defer h.mu.Unlock()
	h.dialing = false
	if err != nil {
		h.backoff = min(max(2*h.backoff, time.Second), time.Minute)
		h.downUntil = time.Now().Add(h.backoff)
		return nil, err
	}
	if h.removed {
		c.close(nil)
		return nil, &connError{addr: h.addr, err: ErrClosed}
	}
	h.backoff, h.downUntil = 0, time.Time{}
	if c.sharding != nil && !s.config.DisableShardAware && !c.sharding.sameAs(h.sharding) {
		h.sharding = c.sharding
	}
	h.conns = append(h.conns, c)
	return c, nil
}

// fill dials the connections h lacks in the background: one, or, to a
// ScyllaDB node, one to each shard that has none.
func (s *Session) fill(h *host) {
	ctx, cancel := context.WithTimeout(s.lifetime(), s.config.ConnectTimeout)
	defer cancel()
	h.mu.Lock()
	sh := h.sharding
	h.mu.Unlock()
	if sh == nil {
		_, _ = s.dialHost(ctx, h)
		return
	}
	defer func() {
		h.mu.Lock()
		h.dialing = false
		h.mu.Unlock()
	}()
	// Without the shard-aware port, a connection lands on whichever shard
	// the node gives it; a few more tries than shards usually covers them.
	for try := 0; try < 2*sh.shards+4; try++ {
		h.mu.Lock()
		shard := h.missingShard()
		noPort := h.noShardPort
		stop := h.removed || h.sharding != sh
		h.mu.Unlock()
		if shard < 0 || stop || ctx.Err() != nil {
			return
		}
		port := sh.port
		if s.config.TLS != nil {
			port = sh.portTLS
		}
		var c *conn
		var err error
		if port > 0 && !noPort {
			hostname, _, _ := net.SplitHostPort(h.addr)
			c, err = dialFrom(ctx, h.addr, net.JoinHostPort(hostname, strconv.Itoa(port)), shardPort(shard, sh.shards, s.next.Add(1)), s.config, s.Keyspace())
			if err != nil {
				if !isAddrInUse(err) {
					// Not reachable, as behind NAT or a firewall: dial the
					// node's port from here on.
					h.mu.Lock()
					h.noShardPort = true
					h.mu.Unlock()
				}
				continue
			}
		} else {
			c, err = dial(ctx, h.addr, s.config, s.Keyspace())
			if err != nil {
				h.markDown()
				return
			}
		}
		h.mu.Lock()
		taken := slices.ContainsFunc(h.conns, func(o *conn) bool { return o.shard == c.shard && !o.closed() })
		if c.shard < 0 || taken || h.removed {
			h.mu.Unlock()
			c.close(nil)
			continue
		}
		h.conns = append(h.conns, c)
		h.mu.Unlock()
	}
}

// missingShard is a shard h has no connection to, or -1. h.mu is held.
func (h *host) missingShard() int {
	have := make([]bool, h.sharding.shards)
	for _, c := range h.conns {
		if c.shard >= 0 && c.shard < len(have) && !c.closed() {
			have[c.shard] = true
		}
	}
	return slices.Index(have, false)
}

func isAddrInUse(err error) bool {
	return errors.Is(err, syscall.EADDRINUSE) || errors.Is(err, syscall.EADDRNOTAVAIL)
}

func (h *host) closeAll() {
	h.mu.Lock()
	h.removed = true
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
	if s.end != nil {
		s.end()
	}
	if c := s.control.Swap(nil); c != nil {
		c.close(nil)
	}
	for _, h := range hosts {
		h.closeAll()
	}
	return nil
}

// isClosed reports whether Close has been called.
func (s *Session) isClosed() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.closed
}

// lifetime is the context of the session's background work, which Close
// ends.
func (s *Session) lifetime() context.Context {
	if s.life == nil {
		return context.Background()
	}
	return s.life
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
