// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/cdc"
)

// StreamOptions choose what a stream source reads.
type StreamOptions struct {
	// Streams are the keys of the streams to read; at least one.
	Streams []string
	// Group and Consumer read as a consumer of a consumer group: the
	// server keeps the group's progress, each entry goes to one consumer
	// of the group, and the source is a cdc.Acker, whose Ack acknowledges
	// the entries up to a Position with XACK. Entries delivered to this
	// consumer before and never acknowledged come again first. Without a
	// Group the source reads every entry, and the program's saved Position
	// is all there is.
	Group    string
	Consumer string
	// CreateGroup creates the group, and the streams, if they do not
	// exist yet, starting at the streams' ends, or their starts with
	// FromStart.
	CreateGroup bool
	// Resume is a Position a source without a Group gave: reading resumes
	// after it. Empty starts at the streams' ends, or their starts with
	// FromStart.
	Resume    cdc.Position
	FromStart bool
	// Count bounds the entries one read takes; 0 means 512.
	Count int
	// Block is how long one read waits for entries before it asks again;
	// 0 means 5 seconds.
	Block time.Duration
}

// NewStreamSource reads stream entries as a cdc.Source, on a connection of
// its own.
//
// Every entry is a cdc.Insert into the table named for its stream, in the
// client's database. Key holds the entry's ID as "id", After its fields,
// as strings, and Committed the time in its ID. Each Change carries a
// Position, from which a source resumes exactly after it: the last entry
// read of every stream, as JSON. A stream trimmed past a Position resumes
// at its first entry left.
func (c *Client) NewStreamSource(ctx context.Context, opts StreamOptions) (cdc.Source, error) {
	if len(opts.Streams) == 0 {
		return nil, errors.New("redis: StreamOptions needs Streams")
	}
	if (opts.Group == "") != (opts.Consumer == "") {
		return nil, errors.New("redis: StreamOptions needs both Group and Consumer, or neither")
	}
	if opts.Group != "" && opts.Resume != "" {
		return nil, errors.New("redis: a consumer group keeps its own position; StreamOptions.Resume is for a source without one")
	}
	if opts.Count <= 0 {
		opts.Count = 512
	}
	if opts.Block <= 0 {
		opts.Block = 5 * time.Second
	}
	if c.closed.Load() {
		return nil, ErrClosed
	}
	seen := make(map[string]bool, len(opts.Streams))
	for _, s := range opts.Streams {
		if seen[s] {
			return nil, fmt.Errorf("redis: stream %q is named twice", s)
		}
		seen[s] = true
	}
	src := &streamSource{client: c, opts: opts, db: strconv.Itoa(c.config.DB), last: map[string]string{}}
	if opts.Resume != "" {
		if err := json.Unmarshal([]byte(opts.Resume), &src.last); err != nil {
			return nil, fmt.Errorf("redis: %q is not a Position of a stream source", opts.Resume)
		}
		for _, s := range opts.Streams {
			if id, ok := src.last[s]; !ok || !validID(id) {
				return nil, fmt.Errorf("redis: the position has no entry ID for stream %q", s)
			}
		}
	}
	conn, err := Connect(ctx, c.config)
	if err != nil {
		return nil, err
	}
	src.conn = conn
	if err := src.start(ctx); err != nil {
		conn.Close(ctx)
		return nil, err
	}
	if opts.Group != "" {
		src.pending = map[string][]string{}
		return &groupSource{src}, nil
	}
	return src, nil
}

type streamSource struct {
	client *Client
	conn   *Conn
	opts   StreamOptions
	db     string
	// last is the ID of the last entry handed on from each stream, or for
	// a group, the ID to read from: 0 for this consumer's history, then >
	// for new entries.
	last map[string]string
	// queue are changes read and not yet handed on.
	queue  []cdc.Change
	err    error
	closed bool

	// pending are the IDs handed on and not yet acknowledged, for a group,
	// in the order they came.
	mu      sync.Mutex
	pending map[string][]string
}

type groupSource struct{ *streamSource }

func validID(id string) bool {
	ms, seq, ok := strings.Cut(id, "-")
	if _, err := strconv.ParseUint(ms, 10, 64); err != nil {
		return false
	}
	if ok {
		if _, err := strconv.ParseUint(seq, 10, 64); err != nil {
			return false
		}
	}
	return true
}

// start finds where each stream is to be read from.
func (s *streamSource) start(ctx context.Context) error {
	if s.opts.Group != "" {
		for _, st := range s.opts.Streams {
			if s.opts.CreateGroup {
				from := "$"
				if s.opts.FromStart {
					from = "0"
				}
				_, err := s.conn.Do(ctx, "XGROUP", "CREATE", st, s.opts.Group, from, "MKSTREAM")
				var e *Error
				if err != nil && !(errors.As(err, &e) && e.Kind == "BUSYGROUP") {
					return err
				}
			}
			s.last[st] = "0"
		}
		return nil
	}
	if s.opts.Resume != "" {
		return nil
	}
	for _, st := range s.opts.Streams {
		if s.opts.FromStart {
			s.last[st] = "0-0"
			continue
		}
		// The ID of the stream's last entry now, so that reading again
		// after an empty read does not skip what came between.
		v, err := s.conn.Do(ctx, "XREVRANGE", st, "+", "-", "COUNT", 1)
		if err != nil {
			return err
		}
		s.last[st] = "0-0"
		if entries, ok := v.([]any); ok && len(entries) > 0 {
			if e, ok := entries[0].([]any); ok && len(e) > 0 {
				if id, ok := e[0].(string); ok {
					s.last[st] = id
				}
			}
		}
	}
	return nil
}

func (s *streamSource) Next(ctx context.Context) (cdc.Change, error) {
	for len(s.queue) == 0 {
		if s.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if s.err != nil {
			return cdc.Change{}, s.err
		}
		if err := s.read(ctx); err != nil {
			if s.conn.broken != nil {
				// The connection is gone; the source with it.
				s.err = err
			}
			return cdc.Change{}, err
		}
	}
	ch := s.queue[0]
	s.queue[0] = cdc.Change{}
	s.queue = s.queue[1:]
	return ch, nil
}

// read reads the next entries into the queue.
func (s *streamSource) read(ctx context.Context) error {
	group := s.opts.Group != ""
	// A group's consumer reads its history, the entries delivered to it
	// before and not acknowledged, of the streams it has not finished,
	// before it waits for new entries.
	streams := s.opts.Streams
	history := false
	if group {
		var unread []string
		for _, st := range s.opts.Streams {
			if s.last[st] != ">" {
				unread = append(unread, st)
			}
		}
		if len(unread) > 0 {
			streams, history = unread, true
		}
	}
	args := make([]any, 0, 10+2*len(streams))
	if group {
		args = append(args, "XREADGROUP", "GROUP", s.opts.Group, s.opts.Consumer)
	} else {
		args = append(args, "XREAD")
	}
	args = append(args, "COUNT", s.opts.Count)
	if !history {
		block := s.opts.Block
		if d, ok := ctx.Deadline(); ok {
			// Ask the server to answer before the caller gives up, which
			// would close the connection.
			if left := time.Until(d) * 3 / 4; left < block {
				block = max(left, time.Millisecond)
			}
		}
		args = append(args, "BLOCK", block.Milliseconds())
	}
	args = append(args, "STREAMS")
	for _, st := range streams {
		args = append(args, st)
	}
	for _, st := range streams {
		args = append(args, s.last[st])
	}
	v, err := s.conn.Do(ctx, args...)
	if err != nil {
		return err
	}
	return s.add(v, streams, history)
}

// add queues the entries of a reply: a map from stream to entries in RESP3,
// an array of stream and entries pairs in RESP2, nil when there were none.
func (s *streamSource) add(v any, streams []string, history bool) error {
	type batch struct {
		stream  string
		entries []any
	}
	var batches []batch
	switch v := v.(type) {
	case nil:
	case Map:
		for _, st := range streams {
			if e, ok := v[st]; ok {
				entries, _ := e.([]any)
				batches = append(batches, batch{st, entries})
			}
		}
	case []any:
		for _, x := range v {
			pair, ok := x.([]any)
			if !ok || len(pair) != 2 {
				return fmt.Errorf("%w: a stream reply is not a stream and its entries", ErrProtocol)
			}
			st, _ := pair[0].(string)
			entries, _ := pair[1].([]any)
			batches = append(batches, batch{st, entries})
		}
	default:
		return fmt.Errorf("%w: a %T stream reply", ErrProtocol, v)
	}
	if history {
		got := map[string]bool{}
		for _, b := range batches {
			got[b.stream] = len(b.entries) > 0
		}
		for _, st := range streams {
			if !got[st] {
				// This consumer's history is read: new entries next.
				s.last[st] = ">"
			}
		}
	}
	for _, b := range batches {
		for _, x := range b.entries {
			e, ok := x.([]any)
			if !ok || len(e) != 2 {
				return fmt.Errorf("%w: a stream entry is not an ID and its fields", ErrProtocol)
			}
			id, ok := e[0].(string)
			if !ok {
				return fmt.Errorf("%w: a stream entry's ID is a %T", ErrProtocol, e[0])
			}
			if history {
				// The next read of history starts after this entry.
				s.last[b.stream] = id
			} else if s.opts.Group == "" {
				s.last[b.stream] = id
			}
			if e[1] == nil {
				// An entry delivered before and deleted since: nothing to
				// hand on, and nothing to wait for.
				if s.opts.Group != "" {
					s.track(b.stream, id)
				}
				continue
			}
			fields, err := StringMap(e[1])
			if err != nil {
				return err
			}
			after := make(map[string]any, len(fields))
			for k, f := range fields {
				after[k] = f
			}
			ch := cdc.Change{
				Op:    cdc.Insert,
				Table: cdc.Table{Database: s.db, Table: b.stream},
				Key:   map[string]any{"id": id},
				After: after,
			}
			if ms, _, _ := strings.Cut(id, "-"); ms != "" {
				if n, err := strconv.ParseInt(ms, 10, 64); err == nil {
					ch.Committed = time.UnixMilli(n)
				}
			}
			if s.opts.Group != "" {
				s.track(b.stream, id)
				ch.Position = s.position(b.stream, id)
			} else {
				ch.Position = s.position("", "")
			}
			s.queue = append(s.queue, ch)
		}
	}
	return nil
}

// position is the source's Position: the last entry handed on from each
// stream, with stream's set to id for a group, whose last is where to read
// from.
func (s *streamSource) position(stream, id string) cdc.Position {
	m := s.last
	if stream != "" {
		m = map[string]string{stream: id}
	}
	b, _ := json.Marshal(m)
	return cdc.Position(b)
}

func (s *streamSource) track(stream, id string) {
	s.mu.Lock()
	s.pending[stream] = append(s.pending[stream], id)
	s.mu.Unlock()
}

// Ack acknowledges, with XACK, every entry handed on up to and including
// the one that carried pos, in pos's stream.
func (g *groupSource) Ack(ctx context.Context, pos cdc.Position) error {
	var m map[string]string
	if err := json.Unmarshal([]byte(pos), &m); err != nil || len(m) == 0 {
		return fmt.Errorf("redis: %q is not a Position of this source", pos)
	}
	var cmds [][]any
	g.mu.Lock()
	for st, id := range m {
		ids := g.pending[st]
		n := 0
		for n < len(ids) && compareIDs(ids[n], id) <= 0 {
			n++
		}
		if n == 0 {
			continue
		}
		cmd := make([]any, 0, 3+n)
		cmd = append(cmd, "XACK", st, g.opts.Group)
		for _, x := range ids[:n] {
			cmd = append(cmd, x)
		}
		cmds = append(cmds, cmd)
		g.pending[st] = ids[n:]
	}
	g.mu.Unlock()
	if len(cmds) == 0 {
		return nil
	}
	replies, err := g.client.Pipeline(ctx, cmds)
	if err != nil {
		return err
	}
	for _, r := range replies {
		if e, ok := r.(*Error); ok {
			return e
		}
	}
	return nil
}

// compareIDs orders two stream entry IDs.
func compareIDs(a, b string) int {
	am, as, _ := strings.Cut(a, "-")
	bm, bs, _ := strings.Cut(b, "-")
	if c := compareDecimal(am, bm); c != 0 {
		return c
	}
	return compareDecimal(as, bs)
}

func compareDecimal(a, b string) int {
	if len(a) != len(b) {
		if len(a) < len(b) {
			return -1
		}
		return 1
	}
	return strings.Compare(a, b)
}

func (s *streamSource) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.conn.Close(ctx)
}

// KeyspaceOptions choose what a keyspace source follows.
type KeyspaceOptions struct {
	// Pattern matches the keys to follow, as KEYS does; empty is every
	// key.
	Pattern string
	// Configure, if set, turns keyspace notifications on with CONFIG SET
	// notify-keyspace-events, to these flags, such as KA. Without it the
	// server must have them on, with K and the event classes wanted.
	Configure string
}

// NewKeyspaceSource follows changes to keys, from keyspace notifications,
// as a cdc.Source.
//
// Notifications say which key changed and how, not to what, and the server
// keeps none: a source hears only what happens while it is connected, so
// its Changes carry no Position. Each has the key as "key" in Key, and the
// event, such as set, hset, lpush, expire or expired, in Statement. An
// event that removes the key (del, expired, evicted, rename_from) is a
// cdc.Delete, new and rename_to a cdc.Insert, and any other a cdc.Update.
// In a cluster, each node notifies of its own keys only: follow each node.
func (c *Client) NewKeyspaceSource(ctx context.Context, opts KeyspaceOptions) (cdc.Source, error) {
	if opts.Configure != "" {
		if _, err := c.Do(ctx, "CONFIG", "SET", "notify-keyspace-events", opts.Configure); err != nil {
			return nil, err
		}
	} else if v, err := c.Do(ctx, "CONFIG", "GET", "notify-keyspace-events"); err == nil {
		// Where CONFIG is allowed, say plainly that nothing will come.
		if m, err := StringMap(v); err == nil {
			if flags, ok := m["notify-keyspace-events"]; ok && !strings.ContainsAny(flags, "K") {
				return nil, fmt.Errorf("redis: keyspace notifications are off (notify-keyspace-events is %q); set KeyspaceOptions.Configure, or turn them on with K and the events wanted", flags)
			}
		}
	}
	pattern := opts.Pattern
	if pattern == "" {
		pattern = "*"
	}
	prefix := "__keyspace@" + strconv.Itoa(c.config.DB) + "__:"
	ps, err := c.PSubscribe(ctx, prefix+pattern)
	if err != nil {
		return nil, err
	}
	return &keyspaceSource{ps: ps, prefix: prefix, db: strconv.Itoa(c.config.DB)}, nil
}

type keyspaceSource struct {
	ps     *PubSub
	prefix string
	db     string
	closed bool
}

func (s *keyspaceSource) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if s.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		m, err := s.ps.Receive(ctx)
		if err != nil {
			return cdc.Change{}, err
		}
		key, ok := strings.CutPrefix(m.Channel, s.prefix)
		if !ok {
			continue
		}
		ch := cdc.Change{
			Table:     cdc.Table{Database: s.db},
			Key:       map[string]any{"key": key},
			Statement: m.Payload,
		}
		switch m.Payload {
		case "del", "expired", "evicted", "rename_from":
			ch.Op = cdc.Delete
		case "new", "rename_to":
			ch.Op = cdc.Insert
		default:
			ch.Op = cdc.Update
		}
		return ch, nil
	}
}

func (s *keyspaceSource) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	s.closed = true
	return s.ps.Close()
}
