// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"errors"
	"fmt"
	"net"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// Client is a connection to a deployment: a standalone server, a replica
// set, or a sharded cluster. It follows the deployment as it changes, keeps
// a pool of connections to each server, and is safe for concurrent use.
type Client struct {
	config   *Config
	topo     *topology
	sessions sessionPool
	closed   atomic.Bool

	clusterTime atomic.Pointer[bson.Raw]
}

// Connect parses uri with ParseConfig and connects.
func Connect(ctx context.Context, uri string) (*Client, error) {
	config, err := ParseConfig(uri)
	if err != nil {
		return nil, err
	}
	return ConnectConfig(ctx, config)
}

// ConnectConfig starts following the deployment config names. It returns
// once monitoring has started, without waiting for a server: Ping finds a
// deployment that is not there.
func ConnectConfig(ctx context.Context, config *Config) (*Client, error) {
	if config == nil {
		return nil, fmt.Errorf("%w: nil Config", ErrInvalidURI)
	}
	if config.LoadBalanced {
		return nil, errors.New("mongo: loadBalanced is not supported yet")
	}
	c := config.Copy()
	if err := c.resolveSRV(ctx, net.DefaultResolver); err != nil {
		return nil, err
	}
	if len(c.Hosts) == 0 {
		return nil, fmt.Errorf("%w: no hosts", ErrInvalidURI)
	}
	if c.WriteConcern != nil && !c.WriteConcern.acknowledged() {
		c.RetryWrites = false
	}
	return &Client{config: c, topo: newTopology(c)}, nil
}

// Disconnect ends the client's sessions on the server and closes every
// connection.
func (c *Client) Disconnect(ctx context.Context) error {
	if c.closed.Load() {
		return ErrClientDisconnected
	}
	if ids := c.sessions.drain(); len(ids) > 0 {
		sctx, cancel := context.WithTimeout(ctx, 2*time.Second)
		for start := 0; start < len(ids); start += 10000 {
			batch := bson.A{}
			for _, id := range ids[start:min(start+10000, len(ids))] {
				batch = append(batch, id)
			}
			_, _, _ = c.execute(sctx, nil, operation{db: "admin", cmd: bson.D{{Key: "endSessions", Value: batch}}, readPref: &ReadPreference{Mode: PrimaryPreferred}})
		}
		cancel()
	}
	c.closed.Store(true)
	c.topo.close()
	return nil
}

func (c *Client) isClosed() bool { return c.closed.Load() }

func (c *Client) sessionTimeout() int64 {
	c.topo.mu.Lock()
	defer c.topo.mu.Unlock()
	if c.topo.sessionTimeout == 0 {
		return 30
	}
	return c.topo.sessionTimeout
}

// Config returns a copy of the client's configuration.
func (c *Client) Config() *Config { return c.config.Copy() }

// Topology reports the deployment's current shape.
func (c *Client) Topology() TopologyKind { return c.topo.Kind() }

// Ping checks that a server fitting rp, primary when nil, answers.
func (c *Client) Ping(ctx context.Context, rp *ReadPreference) error {
	if rp == nil {
		rp = &ReadPreference{}
	}
	_, _, err := c.execute(ctx, nil, operation{db: "admin", cmd: bson.D{{Key: "ping", Value: int32(1)}}, readPref: rp})
	return err
}

// Database returns a handle on a database; nothing is sent.
func (c *Client) Database(name string) *Database {
	return &Database{client: c, name: name, readPref: c.config.ReadPreference, readConcern: c.config.ReadConcern, writeConcern: c.config.WriteConcern}
}

// ListDatabaseNames names the databases matching filter (nil for all).
func (c *Client) ListDatabaseNames(ctx context.Context, filter any) ([]string, error) {
	cmd := bson.D{{Key: "listDatabases", Value: int32(1)}, {Key: "nameOnly", Value: true}}
	if filter != nil {
		cmd = append(cmd, bson.E{Key: "filter", Value: filter})
	}
	r, _, err := c.execute(ctx, sessionFrom(ctx), operation{db: "admin", cmd: cmd, retryable: true})
	if err != nil {
		return nil, err
	}
	var out struct {
		Databases []struct {
			Name string `bson:"name"`
		} `bson:"databases"`
	}
	if err := bson.Unmarshal(r, &out); err != nil {
		return nil, err
	}
	names := make([]string, len(out.Databases))
	for i, d := range out.Databases {
		names[i] = d.Name
	}
	return names, nil
}

type sessionKey struct{}

// NewSessionContext returns a context that carries s: every operation run
// with it runs in the session, and in its transaction.
func NewSessionContext(ctx context.Context, s *Session) context.Context {
	return context.WithValue(ctx, sessionKey{}, s)
}

// SessionFromContext returns the session ctx carries, or nil.
func SessionFromContext(ctx context.Context) *Session {
	s, _ := ctx.Value(sessionKey{}).(*Session)
	return s
}

func sessionFrom(ctx context.Context) *Session { return SessionFromContext(ctx) }

// WithSession runs fn with a context carrying s.
func (c *Client) WithSession(ctx context.Context, s *Session, fn func(ctx context.Context) error) error {
	return fn(NewSessionContext(ctx, s))
}

// UseSession starts a session, runs fn with a context carrying it, and ends
// it.
func (c *Client) UseSession(ctx context.Context, fn func(ctx context.Context) error, opts ...SessionOptions) error {
	s, err := c.StartSession(opts...)
	if err != nil {
		return err
	}
	defer s.EndSession(ctx)
	return fn(NewSessionContext(ctx, s))
}

// operation is one command and how to send it.
type operation struct {
	db   string
	cmd  bson.D
	seqs []sequence
	// write goes to the primary and takes the write concern.
	write bool
	// retryable may be sent again once after a retryable failure: a read,
	// or a write that changes at most one document per statement.
	retryable bool
	// readPref is the read's preference; nil means the collection's.
	readPref *ReadPreference
	// readConcern, when not nil, is attached to a read.
	readConcern *ReadConcern
	// writeConcern is attached to a write.
	writeConcern *WriteConcern
	// server pins the operation to one server, as a getMore must be.
	server *server
	// txnEnd is commitTransaction or abortTransaction.
	txnEnd bool
	// noSession leaves lsid off, for a cursor opened without one.
	noSession bool
	// unacknowledged sends w:0 with moreToCome, waiting for no reply.
	unacknowledged bool
}

// execute runs op in sess, or an implicit session when sess is nil, retrying
// once where the retryable reads and writes specs allow. It returns the
// reply, the server that answered, and the command's error: a CommandError,
// a WriteException (with the reply, whose counts still hold), or a
// NetworkError.
func (c *Client) execute(ctx context.Context, sess *Session, op operation) (bson.Raw, *server, error) {
	if c.isClosed() {
		return nil, nil, ErrClientDisconnected
	}
	if sess != nil && sess.ended {
		return nil, nil, ErrSessionEnded
	}
	if sess != nil && sess.client != c {
		return nil, nil, errors.New("mongo: session belongs to another client")
	}
	implicit := false
	if sess == nil && !op.noSession && !op.unacknowledged {
		sess = c.implicitSession()
		implicit = sess != nil
	}
	if implicit {
		defer sess.endImplicit()
	}
	inTxn := sess.inTxn()
	_, retryableWrites := c.topo.sessions()
	retry := op.retryable && !(inTxn && !op.txnEnd)
	if op.write {
		retry = retry && c.config.RetryWrites && retryableWrites && sess != nil && !op.unacknowledged
	} else {
		retry = retry && c.config.RetryReads
	}
	var txnNumber int64
	if op.write && op.retryable && sess != nil && !inTxn && retryableWrites && c.config.RetryWrites && !op.unacknowledged {
		sess.ss.txnNumber++
		txnNumber = sess.ss.txnNumber
	}
	var lastErr error
	var lastServer *server
	attempts := 1
	if retry {
		attempts = 2
	}
	for attempt := range attempts {
		r, srv, err := c.attempt(ctx, sess, op, txnNumber, inTxn, lastServer)
		if err == nil {
			return r, srv, nil
		}
		if attempt == 0 {
			lastErr = err
		} else if !HasErrorLabel(err, LabelNoWritesPerformed) {
			lastErr = err
		}
		lastServer = srv
		if attempt+1 == attempts || !isRetryable(err, op.write) || ctx.Err() != nil {
			if r != nil {
				return r, srv, lastErr
			}
			return nil, srv, lastErr
		}
		if errors.Is(err, ErrNoServer) {
			return nil, srv, lastErr
		}
	}
	return nil, nil, lastErr
}

func (c *Client) attempt(ctx context.Context, sess *Session, op operation, txnNumber int64, inTxn bool, avoid *server) (bson.Raw, *server, error) {
	srv := op.server
	rp := c.config.ReadPreference
	if op.readPref != nil {
		rp = *op.readPref
	}
	if inTxn && sess.txnOpts.ReadPreference != nil {
		rp = *sess.txnOpts.ReadPreference
	}
	if srv == nil && inTxn && sess.pinned != nil {
		srv = sess.pinned
	}
	if srv == nil {
		var err error
		srv, err = c.topo.selectServer(ctx, rp, op.write)
		if err != nil {
			return nil, nil, err
		}
	}
	if inTxn && c.topo.Kind() == TopologySharded {
		sess.pinned = srv
	}
	body, err := c.buildCommand(sess, op, srv, rp, txnNumber, inTxn)
	if err != nil {
		return nil, srv, err
	}
	m, err := srv.pool.Acquire(ctx, func(err error) error {
		return fmt.Errorf("mongo: waiting for a connection to %s: %w", srv.address, err)
	})
	if err != nil {
		var ne *NetworkError
		if errors.As(err, &ne) {
			c.topo.markUnknown(srv, err)
			if inTxn {
				err = addLabel(err, LabelTransientTransaction)
			}
		}
		return nil, srv, err
	}
	cn := m.Conn
	var tctx context.Context
	var start time.Time
	tracer := c.config.Tracer
	name := op.cmd[0].Key
	if tracer != nil {
		start = time.Now()
		tctx = tracer.TraceCommandStart(ctx, TraceCommandStartData{Database: op.db, CommandName: name, Command: body, Address: srv.address})
	}
	flags := uint32(0)
	if op.unacknowledged {
		flags = flagMoreToCome
	}
	r, err := cn.roundTrip(ctx, body, op.seqs, flags)
	srv.pool.Release(m)
	if tracer != nil {
		tracer.TraceCommandEnd(tctx, TraceCommandEndData{CommandName: name, Duration: time.Since(start), Reply: r, Err: err})
	}
	if r != nil {
		c.gossip(sess, r, inTxn)
	}
	if err == nil && r != nil {
		err = commandError(r)
	}
	if err != nil {
		var ne *NetworkError
		if errors.As(err, &ne) {
			c.topo.markUnknown(srv, err)
			if inTxn && !op.txnEnd {
				err = addLabel(err, LabelTransientTransaction)
			}
			if op.write && op.retryable {
				err = addLabel(err, LabelRetryableWrite)
			}
			if sess != nil {
				sess.ss.dirty = true
			}
		} else if isNotPrimary(err) {
			c.topo.markUnknown(srv, err)
		}
		if inTxn && sess.state == txnStarting && !op.txnEnd {
			sess.state = txnInProgress
		}
		return r, srv, err
	}
	if inTxn && sess.state == txnStarting {
		sess.state = txnInProgress
	}
	return r, srv, nil
}

func (c *Client) buildCommand(sess *Session, op operation, srv *server, rp ReadPreference, txnNumber int64, inTxn bool) ([]byte, error) {
	cmd := make(bson.D, 0, len(op.cmd)+8)
	cmd = append(cmd, op.cmd...)
	cmd = append(cmd, bson.E{Key: "$db", Value: op.db})
	if sess != nil && !op.unacknowledged {
		sess.ss.lastUse = time.Now()
		cmd = append(cmd, bson.E{Key: "lsid", Value: sess.ss.id})
		if inTxn {
			cmd = append(cmd, bson.E{Key: "txnNumber", Value: sess.ss.txnNumber})
			if sess.state == txnStarting {
				cmd = append(cmd, bson.E{Key: "startTransaction", Value: true})
				rc := sess.txnOpts.ReadConcern
				if rc == nil && c.config.ReadConcern.Level != "" {
					rc = &c.config.ReadConcern
				}
				if d := sess.readConcernDoc(rc); d != nil {
					cmd = append(cmd, bson.E{Key: "readConcern", Value: d})
				}
			}
			cmd = append(cmd, bson.E{Key: "autocommit", Value: false})
			if op.txnEnd && sess.recoveryToken != nil {
				cmd = append(cmd, bson.E{Key: "recoveryToken", Value: sess.recoveryToken})
			}
		} else if txnNumber != 0 {
			cmd = append(cmd, bson.E{Key: "txnNumber", Value: txnNumber})
		}
	}
	if !inTxn && !op.write && op.readConcern != nil {
		if d := sess.readConcernDoc(op.readConcern); d != nil {
			cmd = append(cmd, bson.E{Key: "readConcern", Value: d})
		}
	} else if !inTxn && !op.write && sess != nil && (sess.causal || sess.snapshot) {
		if d := sess.readConcernDoc(&ReadConcern{}); d != nil {
			cmd = append(cmd, bson.E{Key: "readConcern", Value: d})
		}
	}
	if op.write && (!inTxn || op.txnEnd) {
		wc := op.writeConcern
		if op.unacknowledged {
			wc = &WriteConcern{W: 0}
		}
		if d := wc.document(); len(d) > 0 {
			cmd = append(cmd, bson.E{Key: "writeConcern", Value: d})
		}
	}
	if ct := c.newestClusterTime(sess); ct != nil {
		cmd = append(cmd, bson.E{Key: "$clusterTime", Value: ct})
	}
	if !op.write && !inTxn {
		c.topo.mu.Lock()
		kind, srvKind := c.topo.kind, srv.desc.kind
		c.topo.mu.Unlock()
		switch {
		case srvKind == Mongos && rp.Mode != Primary:
			cmd = append(cmd, bson.E{Key: "$readPreference", Value: rp.document()})
		case kind == TopologySingle && srvKind != Mongos:
			mode := rp
			if mode.Mode == Primary {
				mode = ReadPreference{Mode: PrimaryPreferred}
			}
			cmd = append(cmd, bson.E{Key: "$readPreference", Value: mode.document()})
		case srvKind != Mongos && rp.Mode != Primary:
			cmd = append(cmd, bson.E{Key: "$readPreference", Value: rp.document()})
		}
	}
	return bson.Marshal(cmd)
}

// readConcernDoc is rc with the session's afterClusterTime or atClusterTime;
// nil when there is nothing to send.
func (s *Session) readConcernDoc(rc *ReadConcern) bson.D {
	var d bson.D
	if rc != nil && rc.Level != "" {
		d = append(d, bson.E{Key: "level", Value: rc.Level})
	}
	if s != nil && s.snapshot {
		if len(d) == 0 {
			d = append(d, bson.E{Key: "level", Value: "snapshot"})
		}
		if s.snapshotTime != nil {
			d = append(d, bson.E{Key: "atClusterTime", Value: *s.snapshotTime})
		}
	} else if s != nil && s.causal && s.operationTime != nil {
		d = append(d, bson.E{Key: "afterClusterTime", Value: *s.operationTime})
	}
	return d
}

func (c *Client) newestClusterTime(sess *Session) bson.Raw {
	var newest bson.Raw
	if p := c.clusterTime.Load(); p != nil {
		newest = *p
	}
	if sess != nil && sess.clusterTime != nil && clusterTimeAfter(sess.clusterTime, newest) {
		newest = sess.clusterTime
	}
	return newest
}

func clusterTimeAfter(a, b bson.Raw) bool {
	if b == nil {
		return a != nil
	}
	ta, _ := a.Lookup("clusterTime").Timestamp()
	tb, _ := b.Lookup("clusterTime").Timestamp()
	return ta.Compare(tb) > 0
}

// gossip takes $clusterTime, operationTime and a transaction's recovery
// token from a reply.
func (c *Client) gossip(sess *Session, r bson.Raw, inTxn bool) {
	if ct, ok := r.Lookup("$clusterTime").Document(); ok {
		ct = append(bson.Raw(nil), ct...)
		for {
			old := c.clusterTime.Load()
			if old != nil && !clusterTimeAfter(ct, *old) {
				break
			}
			if c.clusterTime.CompareAndSwap(old, &ct) {
				break
			}
		}
		if sess != nil && clusterTimeAfter(ct, sess.clusterTime) {
			sess.clusterTime = ct
		}
	}
	if sess == nil {
		return
	}
	if ts, ok := r.Lookup("operationTime").Timestamp(); ok {
		sess.AdvanceOperationTime(ts)
	}
	if sess.snapshot && sess.snapshotTime == nil {
		if ts, ok := r.Lookup("atClusterTime").Timestamp(); ok {
			sess.snapshotTime = &ts
		} else if ts, ok := r.Lookup("cursor", "atClusterTime").Timestamp(); ok {
			sess.snapshotTime = &ts
		}
	}
	if inTxn {
		if tok, ok := r.Lookup("recoveryToken").Document(); ok {
			sess.recoveryToken = append(bson.Raw(nil), tok...)
		}
	}
}
