// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"context"
	"errors"
	"fmt"
	"net"
	"strconv"
	"sync"
	"time"

	"github.com/gsoultan/caduceus/cdc"
	"github.com/gsoultan/caduceus/codec"
	"github.com/gsoultan/caduceus/wire"
)

// SourceOptions say which slot and publications a Source reads.
type SourceOptions struct {
	// Slot is the logical replication slot, which must use pgoutput.
	Slot string
	// CreateSlot creates Slot if it does not exist; Temporary makes it a
	// temporary slot, dropped when the connection closes.
	CreateSlot bool
	Temporary  bool
	// Publications name the tables to follow.
	Publications []string
	// Resume is a Position a Source gave before. Empty resumes from where the
	// slot last confirmed.
	Resume cdc.Position
	// StatusInterval is how often the confirmed position is reported to the
	// server while reading; zero means 10 seconds.
	StatusInterval time.Duration
}

// Source reads a logical replication slot as a cdc.Source and a cdc.Acker.
//
// It needs a connection opened with replication=database. Changes come
// whole transaction by whole transaction, in commit order; the last change of
// each carries the Position of its commit, a PostgreSQL LSN, which Ack
// confirms to the slot so that the server may recycle the WAL before it. Until
// a Position is acked, a restart resends from the last one that was.
//
// Values are decoded from pgoutput's text with codec.Natural, by each
// column's type: int64, float64, bool, string, time.Time, []byte and so on.
// A TOASTed value that did not change is left out of After. Before holds what
// the table's REPLICA IDENTITY sends: the key columns by default, the whole
// row under REPLICA IDENTITY FULL. A Truncate is one change per table.
type Source struct {
	conn    *wire.Conn
	decoder *Decoder
	opts    SourceOptions

	held    *cdc.Change
	pending []cdc.Change

	mu         sync.Mutex
	acked      LSN
	lastStatus time.Time
	closed     bool
	err        error
}

// NewSource starts streaming from opts.Slot on conn, a connection opened
// with replication=database, which the Source owns from then on.
func NewSource(ctx context.Context, conn *wire.Conn, opts SourceOptions) (*Source, error) {
	if err := ValidSlotName(opts.Slot); err != nil {
		return nil, err
	}
	if len(opts.Publications) == 0 {
		return nil, errors.New("replication: a Source needs at least one publication")
	}
	if opts.CreateSlot {
		_, err := CreateReplicationSlot(ctx, conn, opts.Slot, "pgoutput", SlotOptions{Temporary: opts.Temporary, Snapshot: "noexport"})
		var pgErr *wire.Error
		if err != nil && !(errors.As(err, &pgErr) && pgErr.SQLState() == "42710") { // duplicate_object
			return nil, err
		}
	}
	var start LSN
	if opts.Resume != "" {
		lsn, err := ParseLSN(string(opts.Resume))
		if err != nil {
			return nil, fmt.Errorf("replication: Resume is not an LSN: %w", err)
		}
		start = lsn
	}
	args := PgoutputOptions{ProtoVersion: 1, Publications: opts.Publications}.Args()
	if err := StartReplication(ctx, conn, opts.Slot, start, StartOptions{PluginArgs: args}); err != nil {
		return nil, err
	}
	return &Source{conn: conn, decoder: NewDecoder(), opts: opts, acked: start, lastStatus: time.Now()}, nil
}

func (s *Source) interval() time.Duration {
	if s.opts.StatusInterval > 0 {
		return s.opts.StatusInterval
	}
	return 10 * time.Second
}

// Next returns the next row change.
func (s *Source) Next(ctx context.Context) (cdc.Change, error) {
	for {
		if s.closed {
			return cdc.Change{}, cdc.ErrClosed
		}
		if s.err != nil {
			return cdc.Change{}, s.err
		}
		if len(s.pending) > 0 {
			ch := s.pending[0]
			s.pending = s.pending[1:]
			return ch, nil
		}
		if err := s.step(ctx); err != nil {
			s.err = err
			return cdc.Change{}, err
		}
	}
}

// step reads one message, queueing what it yields.
func (s *Source) step(ctx context.Context) error {
	if time.Since(s.lastStatus) >= s.interval() {
		if err := s.sendStatus(ctx, false); err != nil {
			return err
		}
	}
	// Receive leaves the connection intact on a timeout, so a quiet stream
	// times out every interval to report status, and a context that ends
	// does the same before Next returns its error.
	netConn := s.conn.NetConn()
	deadline := time.Now().Add(s.interval())
	if d, ok := ctx.Deadline(); ok && d.Before(deadline) {
		deadline = d
	}
	_ = netConn.SetReadDeadline(deadline)
	interrupted := make(chan struct{})
	stop := context.AfterFunc(ctx, func() {
		defer close(interrupted)
		_ = netConn.SetReadDeadline(time.Unix(1, 0))
	})
	kind, body, err := s.conn.Receive()
	if !stop() {
		// The interruption runs on a goroutine of its own, which stop does
		// not wait for: cleared before it is done, the deadline could go
		// into the past after, for the next step to time out on at once.
		<-interrupted
	}
	_ = netConn.SetReadDeadline(time.Time{})
	if err != nil {
		var ne net.Error
		if errors.As(err, &ne) && ne.Timeout() {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			return nil
		}
		return err
	}
	if kind != wire.MsgCopyData || len(body) == 0 {
		return nil
	}
	switch body[0] {
	case PrimaryKeepalive:
		k, err := ParseKeepalive(body)
		if err != nil {
			return err
		}
		if k.ReplyRequested {
			return s.sendStatus(ctx, false)
		}
		return nil
	case XLogData:
	default:
		return nil
	}
	rec, err := ParseXLogData(body)
	if err != nil {
		return err
	}
	return s.record(rec.Data)
}

func (s *Source) record(data []byte) error {
	if len(data) > 0 && data[0] == msgTruncate {
		m, err := ParseMessage(data, false)
		if err != nil {
			return err
		}
		for _, id := range m.(*TruncateMessage).RelationIDs {
			if rel, ok := s.decoder.Relation(id); ok {
				s.hold(cdc.Change{Op: cdc.Truncate, Table: cdc.Table{Database: "", Schema: rel.Namespace, Table: rel.Name}, TxID: s.txID(), Committed: s.decoder.Transaction().Committed})
			}
		}
		return nil
	}
	isCommit := len(data) > 0 && data[0] == msgCommit
	change, ok, err := s.decoder.Decode(data)
	if err != nil {
		return err
	}
	if isCommit {
		if s.held != nil {
			s.held.Position = cdc.Position(s.decoder.CommitEnd().String())
			s.pending = append(s.pending, *s.held)
			s.held = nil
		}
		return nil
	}
	if !ok {
		return nil
	}
	ch, err := toCDC(change, s.txID())
	if err != nil {
		return err
	}
	s.hold(ch)
	return nil
}

// hold keeps one change back, so that the last change of a transaction can
// be given its commit's position.
func (s *Source) hold(ch cdc.Change) {
	if s.held != nil {
		s.pending = append(s.pending, *s.held)
	}
	s.held = &ch
}

func (s *Source) txID() string {
	return strconv.FormatUint(uint64(s.decoder.Transaction().XID), 10)
}

func toCDC(c Change, txID string) (cdc.Change, error) {
	ch := cdc.Change{Table: cdc.Table{Schema: c.Relation.Namespace, Table: c.Relation.Name}, TxID: txID, Committed: c.Transaction.Committed}
	switch c.Op {
	case Insert:
		ch.Op = cdc.Insert
	case Update:
		ch.Op = cdc.Update
	case Delete:
		ch.Op = cdc.Delete
	}
	var err error
	if ch.Before, err = natural(c.Relation, c.Before); err != nil {
		return ch, err
	}
	if ch.After, err = natural(c.Relation, c.After); err != nil {
		return ch, err
	}
	keyFrom := ch.After
	if keyFrom == nil || ch.Before != nil {
		if ch.Before != nil {
			keyFrom = ch.Before
		}
	}
	if keyFrom != nil {
		for i, name := range c.Relation.Columns {
			if c.Relation.Key[i] {
				if v, ok := keyFrom[name]; ok {
					if ch.Key == nil {
						ch.Key = map[string]any{}
					}
					ch.Key[name] = v
				}
			}
		}
	}
	return ch, nil
}

// natural decodes a row's text values by their column types.
func natural(rel *Relation, row map[string]any) (map[string]any, error) {
	if row == nil {
		return nil, nil
	}
	out := make(map[string]any, len(row))
	for i, name := range rel.Columns {
		v, present := row[name]
		if !present {
			continue
		}
		if v == nil {
			out[name] = nil
			continue
		}
		text, _ := v.(string)
		decoded, err := codec.Natural(rel.Types[i], 0, []byte(text))
		if err != nil {
			return nil, fmt.Errorf("replication: column %s.%s: %w", rel.Name, name, err)
		}
		out[name] = decoded
	}
	return out, nil
}

// Ack confirms every change up to and including the one that carried pos:
// the slot moves past it and the server may recycle the WAL before it. It
// takes effect at the next status update, sent within StatusInterval, or at
// once when the Source is next waiting on the server.
func (s *Source) Ack(ctx context.Context, pos cdc.Position) error {
	lsn, err := ParseLSN(string(pos))
	if err != nil {
		return fmt.Errorf("replication: %q is not a Position of this source", pos)
	}
	s.mu.Lock()
	if lsn > s.acked {
		s.acked = lsn
	}
	s.mu.Unlock()
	return nil
}

func (s *Source) sendStatus(ctx context.Context, reply bool) error {
	s.mu.Lock()
	lsn := s.acked
	s.mu.Unlock()
	s.lastStatus = time.Now()
	return SendStandbyStatusUpdate(ctx, s.conn, StandbyStatusUpdate{WALWritePosition: lsn, WALFlushPosition: lsn, WALApplyPosition: lsn, ReplyRequested: reply})
}

// Close reports the acked position one last time and closes the connection.
func (s *Source) Close(ctx context.Context) error {
	if s.closed {
		return nil
	}
	s.closed = true
	if s.err == nil {
		_ = s.sendStatus(ctx, false)
	}
	return s.conn.Close(ctx)
}

var (
	_ cdc.Source = (*Source)(nil)
	_ cdc.Acker  = (*Source)(nil)
)
