// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"crypto/rand"
	"errors"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// serverSession is a logical session id on the server, reused across
// Sessions as the sessions spec allows.
type serverSession struct {
	id        bson.D
	txnNumber int64
	lastUse   time.Time
	dirty     bool
}

func newServerSession() *serverSession {
	var uuid [16]byte
	_, _ = rand.Read(uuid[:])
	uuid[6] = uuid[6]&0x0f | 0x40
	uuid[8] = uuid[8]&0x3f | 0x80
	return &serverSession{id: bson.D{{Key: "id", Value: bson.Binary{Subtype: bson.BinaryUUID, Data: uuid[:]}}}}
}

type sessionPool struct {
	mu   sync.Mutex
	free []*serverSession
}

func (p *sessionPool) get(timeoutMinutes int64) *serverSession {
	p.mu.Lock()
	defer p.mu.Unlock()
	for len(p.free) > 0 {
		s := p.free[len(p.free)-1]
		p.free = p.free[:len(p.free)-1]
		if time.Since(s.lastUse) < time.Duration(timeoutMinutes-1)*time.Minute {
			return s
		}
	}
	return newServerSession()
}

func (p *sessionPool) put(s *serverSession, timeoutMinutes int64) {
	if s.dirty || time.Since(s.lastUse) >= time.Duration(timeoutMinutes-1)*time.Minute {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	p.free = append(p.free, s)
}

func (p *sessionPool) drain() []bson.D {
	p.mu.Lock()
	defer p.mu.Unlock()
	ids := make([]bson.D, 0, len(p.free))
	for _, s := range p.free {
		ids = append(ids, s.id)
	}
	p.free = nil
	return ids
}

type txnState uint8

const (
	txnNone txnState = iota
	txnStarting
	txnInProgress
	txnCommitted
	txnAborted
)

// TransactionOptions are a transaction's concerns; what is left nil comes
// from the session, then the Client.
type TransactionOptions struct {
	ReadConcern    *ReadConcern
	WriteConcern   *WriteConcern
	ReadPreference *ReadPreference
	// MaxCommitTime bounds the commit on the server.
	MaxCommitTime time.Duration
}

// SessionOptions configure a Session.
type SessionOptions struct {
	// CausalConsistency makes each read see the session's earlier writes;
	// on by default for an explicit session, as the spec says.
	CausalConsistency *bool
	// Snapshot reads every read at one point in time; it cannot be combined
	// with CausalConsistency or transactions.
	Snapshot bool
	// DefaultTransactionOptions apply to every transaction in the session.
	DefaultTransactionOptions TransactionOptions
}

// Session is a logical session: causally consistent reads, and the
// transactions. A Session belongs to one goroutine at a time.
type Session struct {
	client   *Client
	ss       *serverSession
	implicit bool
	ended    bool

	causal        bool
	snapshot      bool
	snapshotTime  *bson.Timestamp
	operationTime *bson.Timestamp
	clusterTime   bson.Raw

	state         txnState
	txnOpts       TransactionOptions
	defaults      TransactionOptions
	pinned        *server
	recoveryToken bson.Raw
	committedOnce bool
}

// StartSession starts an explicit session. End it with EndSession.
func (c *Client) StartSession(opts ...SessionOptions) (*Session, error) {
	if c.isClosed() {
		return nil, ErrClientDisconnected
	}
	var o SessionOptions
	if len(opts) > 0 {
		o = opts[0]
	}
	if o.Snapshot && o.CausalConsistency != nil && *o.CausalConsistency {
		return nil, errors.New("mongo: a snapshot session cannot be causally consistent")
	}
	s := &Session{client: c, ss: c.sessions.get(c.sessionTimeout()), causal: !o.Snapshot, snapshot: o.Snapshot, defaults: o.DefaultTransactionOptions}
	if o.CausalConsistency != nil {
		s.causal = *o.CausalConsistency
	}
	return s, nil
}

func (c *Client) implicitSession() *Session {
	if ok, _ := c.topo.sessions(); !ok {
		return nil
	}
	return &Session{client: c, ss: c.sessions.get(c.sessionTimeout()), implicit: true}
}

// EndSession ends the session, aborting a transaction it left open.
func (s *Session) EndSession(ctx context.Context) {
	if s == nil || s.ended {
		return
	}
	if s.state == txnStarting || s.state == txnInProgress {
		_ = s.AbortTransaction(ctx)
	}
	s.ended = true
	s.client.sessions.put(s.ss, s.client.sessionTimeout())
}

func (s *Session) endImplicit() {
	if s != nil && s.implicit && !s.ended {
		s.ended = true
		s.client.sessions.put(s.ss, s.client.sessionTimeout())
	}
}

// ID returns the session's lsid document.
func (s *Session) ID() bson.D { return s.ss.id }

// OperationTime is the server's time of the session's last operation.
func (s *Session) OperationTime() *bson.Timestamp { return s.operationTime }

// AdvanceOperationTime moves the operation time forward, to read another
// session's writes causally.
func (s *Session) AdvanceOperationTime(t bson.Timestamp) {
	if s.operationTime == nil || s.operationTime.Compare(t) < 0 {
		s.operationTime = &t
	}
}

// ClusterTime is the newest $clusterTime the session has seen.
func (s *Session) ClusterTime() bson.Raw { return s.clusterTime }

// InTransaction reports whether a transaction is open.
func (s *Session) InTransaction() bool { return s.state == txnStarting || s.state == txnInProgress }

func (s *Session) inTxn() bool { return s != nil && s.InTransaction() }

// StartTransaction opens a transaction; the session's next operations run
// inside it until CommitTransaction or AbortTransaction.
func (s *Session) StartTransaction(opts ...TransactionOptions) error {
	if s.ended {
		return ErrSessionEnded
	}
	if s.InTransaction() {
		return ErrTransactionInProgress
	}
	if s.snapshot {
		return errors.New("mongo: transactions are not supported in snapshot sessions")
	}
	if _, retryable := s.client.topo.sessions(); !retryable {
		return errors.New("mongo: transactions need a replica set or a sharded cluster")
	}
	o := s.defaults
	if len(opts) > 0 {
		x := opts[0]
		if x.ReadConcern != nil {
			o.ReadConcern = x.ReadConcern
		}
		if x.WriteConcern != nil {
			o.WriteConcern = x.WriteConcern
		}
		if x.ReadPreference != nil {
			o.ReadPreference = x.ReadPreference
		}
		if x.MaxCommitTime > 0 {
			o.MaxCommitTime = x.MaxCommitTime
		}
	}
	if o.WriteConcern != nil && !o.WriteConcern.acknowledged() {
		return errors.New("mongo: a transaction's write concern must be acknowledged")
	}
	s.ss.txnNumber++
	s.state = txnStarting
	s.txnOpts = o
	s.pinned = nil
	s.recoveryToken = nil
	s.committedOnce = false
	return nil
}

func (s *Session) txnWriteConcern() *WriteConcern {
	if s.txnOpts.WriteConcern != nil {
		return s.txnOpts.WriteConcern
	}
	return s.client.config.WriteConcern
}

// CommitTransaction commits; it may be called again after an
// UnknownTransactionCommitResult to retry.
func (s *Session) CommitTransaction(ctx context.Context) error {
	switch s.state {
	case txnNone:
		return ErrNoTransaction
	case txnAborted:
		return errors.New("mongo: cannot commit after aborting")
	case txnStarting:
		// Nothing was sent: nothing to commit.
		s.state = txnCommitted
		s.committedOnce = true
		return nil
	}
	retry := s.state == txnCommitted
	s.state = txnInProgress
	wc := s.txnWriteConcern()
	if retry || s.committedOnce {
		w := WriteConcern{W: "majority", WTimeout: 10 * time.Second}
		if wc != nil {
			w.Journal = wc.Journal
			if wc.WTimeout > 0 {
				w.WTimeout = wc.WTimeout
			}
		}
		wc = &w
	}
	cmd := bson.D{{Key: "commitTransaction", Value: int32(1)}}
	if s.txnOpts.MaxCommitTime > 0 {
		cmd = append(cmd, bson.E{Key: "maxTimeMS", Value: int64(s.txnOpts.MaxCommitTime / time.Millisecond)})
	}
	_, _, err := s.client.execute(ctx, s, operation{db: "admin", cmd: cmd, write: true, retryable: true, writeConcern: wc, txnEnd: true})
	s.state = txnCommitted
	s.committedOnce = true
	if err != nil {
		if IsNetworkError(err) || IsTimeout(err) || HasErrorLabel(err, LabelRetryableWrite) || isWriteConcernFailure(err) {
			err = addLabel(err, LabelUnknownCommitResult)
		}
		return err
	}
	return nil
}

func isWriteConcernFailure(err error) bool {
	var we *WriteException
	return errors.As(err, &we) && we.WriteConcernError != nil && we.WriteConcernError.Code != 79 && we.WriteConcernError.Code != 100
}

// AbortTransaction aborts; an error from the server is ignored, as the spec
// says, since the transaction ends either way.
func (s *Session) AbortTransaction(ctx context.Context) error {
	switch s.state {
	case txnNone:
		return ErrNoTransaction
	case txnCommitted:
		return errors.New("mongo: cannot abort after committing")
	case txnAborted:
		return errors.New("mongo: already aborted")
	case txnStarting:
		s.state = txnAborted
		return nil
	}
	_, _, _ = s.client.execute(ctx, s, operation{db: "admin", cmd: bson.D{{Key: "abortTransaction", Value: int32(1)}}, write: true, retryable: true, writeConcern: s.txnWriteConcern(), txnEnd: true})
	s.state = txnAborted
	s.pinned = nil
	return nil
}

// WithTransaction runs fn in a transaction and commits it, retrying the
// whole of it on a TransientTransactionError and the commit on an
// UnknownTransactionCommitResult, for up to two minutes, as the convenient
// transactions spec says. fn must be safe to run more than once.
func (s *Session) WithTransaction(ctx context.Context, fn func(ctx context.Context) (any, error), opts ...TransactionOptions) (any, error) {
	start := time.Now()
	const limit = 120 * time.Second
	for {
		if err := s.StartTransaction(opts...); err != nil {
			return nil, err
		}
		result, err := fn(ctx)
		if err != nil {
			if s.InTransaction() {
				_ = s.AbortTransaction(ctx)
			}
			if HasErrorLabel(err, LabelTransientTransaction) && time.Since(start) < limit {
				continue
			}
			return nil, err
		}
		if !s.InTransaction() {
			return result, nil
		}
		for {
			err = s.CommitTransaction(ctx)
			if err == nil {
				return result, nil
			}
			if HasErrorLabel(err, LabelUnknownCommitResult) && !IsTimeout(err) && time.Since(start) < limit {
				continue
			}
			break
		}
		if HasErrorLabel(err, LabelTransientTransaction) && time.Since(start) < limit {
			continue
		}
		return nil, err
	}
}

type labeledError struct {
	error
	label string
}

func (e *labeledError) Unwrap() error { return e.error }
func (e *labeledError) HasLabel(l string) bool {
	return l == e.label || HasErrorLabel(e.error, l)
}

func addLabel(err error, label string) error {
	if HasErrorLabel(err, label) {
		return err
	}
	return &labeledError{error: err, label: label}
}
