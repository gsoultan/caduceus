// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package redis

import (
	"context"
	"errors"
	"fmt"
	"sync"
	"sync/atomic"
	"time"
)

// A shared connection carries the commands of every caller at once: each
// caller appends its command to the connection's buffer, a writer sends
// whatever has gathered in one write, and a reader hands each reply to the
// caller waiting longest. Many callers thus cost one system call each way
// per batch instead of per command, and none of them waits for a connection
// of its own.
//
// Redis answers a connection's commands in order, so the replies match the
// queue of callers one for one. A command that blocks the connection
// (BLPOP), or changes its state (SELECT, MULTI, SUBSCRIBE), would hold up or
// confuse the others: those go to the pool instead; see dedicated.

// maxInflight bounds the calls waiting on one shared connection, so that
// callers faster than the server wait for room rather than pile up
// commands in the client's memory and replies in the server's.
const maxInflight = 4096

// stallGrace is how long a shared connection may go without a reply after
// the caller of the oldest call it waits on gave up on it: then the server
// is taken to be stuck, and the connection is closed, as a pooled
// connection is closed when its caller gives up.
var stallGrace = 2 * time.Second

// call is one caller's commands on a shared connection.
type call struct {
	// want is how many replies the call waits for, and got how many have
	// come. One reply is rep; more are replies, untyped.
	want, got int
	replies   []any
	rep       reply
	// parse reads a call of one reply.
	parse parser
	// gen is the shared connection's buffer the call's commands went
	// into, at start up to end.
	gen        uint64
	start, end int
	err        error
	done       chan struct{}
	// state is waiting, then answered by the reader or abandoned by the
	// caller, whichever comes first. An abandoned call is the reader's to
	// recycle; an answered one the caller's.
	state atomic.Int32
	// fill is a GetCached miss, whose GET of fillKey is cached as it is
	// read, if no invalidation came since fillGen; see readLoop.
	fill    bool
	fillKey string
	fillGen uint64
}

const (
	callWaiting int32 = iota
	callAnswered
	callAbandoned
)

var calls = sync.Pool{New: func() any { return &call{done: make(chan struct{}, 1)} }}

func newCall(want int, parse parser) *call {
	c := calls.Get().(*call)
	c.want, c.parse = want, parse
	if parse == nil || want > 1 {
		c.parse = parseAny
	}
	if want > 1 {
		c.replies = make([]any, 0, want)
	}
	return c
}

func (c *call) recycle() {
	c.want, c.got = 0, 0
	c.replies, c.rep, c.parse, c.err = nil, reply{}, nil, nil
	c.fill, c.fillKey, c.fillGen = false, "", 0
	c.state.Store(callWaiting)
	calls.Put(c)
}

// answer hands the call back to its caller, or recycles it if the caller
// gave up.
func (c *call) answer() {
	if c.state.CompareAndSwap(callWaiting, callAnswered) {
		c.done <- struct{}{}
		return
	}
	c.recycle()
}

// wait waits for a call's replies, or for ctx to end, and recycles the
// call. A call given up on is left for the reader, which reads its replies
// and drops them.
func (c *call) wait(ctx context.Context, s *shared) ([]any, reply, error) {
	select {
	case <-c.done:
	case <-ctx.Done():
		// Checked before the call is given up, while no one else can
		// recycle it.
		if s.withdraw(c) {
			c.recycle()
			return nil, reply{}, ctx.Err()
		}
		oldest, answered := s.oldest(c)
		if c.state.CompareAndSwap(callWaiting, callAbandoned) {
			if oldest {
				s.watch(answered)
			}
			return nil, reply{}, ctx.Err()
		}
		<-c.done
	}
	replies, rep, err := c.replies, c.rep, c.err
	c.recycle()
	return replies, rep, err
}

// shared is one shared connection.
type shared struct {
	conn *Conn

	mu sync.Mutex
	// buf gathers the commands not yet written, and queue the calls whose
	// replies are still to come, in the order they were appended.
	buf    cmdBuf
	queue  []*call
	head   int
	kicked bool
	// err is why the connection stopped; nothing is appended after.
	err error

	// dead is set once err is, to be read without the lock.
	dead atomic.Bool
	// gen counts the buffers the writer has taken.
	gen uint64
	// answered counts the calls answered, to tell a stuck server.
	answered uint64
	// slots bounds the calls in flight; see maxInflight.
	slots chan struct{}

	kick chan struct{}
	quit chan struct{}
	once sync.Once

	// cache, if set, is the client-side cache whose keys the connection
	// tracks: it fills it and passes on the server's invalidations.
	cache *cache
}

func startShared(conn *Conn, wg *sync.WaitGroup, cache *cache) *shared {
	s := &shared{conn: conn, kick: make(chan struct{}, 1), quit: make(chan struct{}), slots: make(chan struct{}, maxInflight), cache: cache}
	wg.Add(2)
	go func() { defer wg.Done(); s.writeLoop() }()
	go func() { defer wg.Done(); s.readLoop() }()
	return s
}

// errUnsent is a call refused before anything of it was sent, which may be
// tried again elsewhere.
type errUnsent struct{ err error }

func (e errUnsent) Error() string { return e.err.Error() }

// enqueue appends what encode writes, the call's commands. Nothing is sent
// if it fails.
func (s *shared) enqueue(ctx context.Context, c *call, encode func(*cmdBuf) error) error {
	select {
	case s.slots <- struct{}{}:
	default:
		select {
		case s.slots <- struct{}{}:
		case <-ctx.Done():
			return ctx.Err()
		case <-s.quit:
			return errUnsent{ErrClosed}
		}
	}
	s.mu.Lock()
	if s.err != nil {
		err := s.err
		s.mu.Unlock()
		<-s.slots
		return errUnsent{err}
	}
	start := len(s.buf.b)
	if err := encode(&s.buf); err != nil {
		s.buf.truncate(start)
		s.mu.Unlock()
		<-s.slots
		return err
	}
	c.gen, c.start, c.end = s.gen, start, len(s.buf.b)
	s.queue = append(s.queue, c)
	wake := !s.kicked
	s.kicked = true
	s.mu.Unlock()
	if wake {
		select {
		case s.kick <- struct{}{}:
		default:
		}
	}
	return nil
}

func (s *shared) writeLoop() {
	var out cmdBuf
	for {
		select {
		case <-s.kick:
		case <-s.quit:
			return
		}
		s.mu.Lock()
		out, s.buf = s.buf, out
		s.gen++
		s.kicked = false
		s.mu.Unlock()
		if len(out.b) == 0 {
			continue
		}
		err := out.writeTo(s.conn.netConn)
		// Emptied whatever happened, to let go of the strings it held.
		out.reset()
		if err != nil {
			s.stop(&ConnError{Err: err})
			return
		}
	}
}

func (s *shared) readLoop() {
	r := &s.conn.r
	for {
		// Wait for the next reply's first byte, so that a push message
		// can be told from a reply before a call's parser reads it.
		b, err := r.r.Peek(1)
		if err != nil {
			s.stop(err)
			return
		}
		s.mu.Lock()
		var c *call
		var parse parser
		unsent := false
		if s.head < len(s.queue) {
			c = s.queue[s.head]
			parse = c.parse
			// The call is still in the buffer the writer has yet to take:
			// nothing of it was sent, and its caller may yet withdraw and
			// recycle it while its reply is read.
			unsent = c.gen == s.gen
		}
		s.mu.Unlock()
		if unsent && b[0] != '>' {
			s.stop(&ConnError{Err: errors.New("a reply to a command not sent")})
			return
		}
		if b[0] == '>' || c == nil {
			// Out of band, such as a tracking invalidation. A reply with no
			// call waiting for it is a broken connection.
			v, err := r.reply()
			if err != nil {
				s.stop(err)
				return
			}
			p, ok := v.(Push)
			if !ok {
				s.stop(&ConnError{Err: errors.New("a reply nothing asked for")})
				return
			}
			if s.cache != nil {
				s.cache.push(p)
			}
			continue
		}
		rep, err := parse(r)
		if err != nil {
			s.stop(err)
			return
		}
		// Once stopped, the call is stop's to answer, and may be gone.
		s.mu.Lock()
		if s.err != nil {
			s.mu.Unlock()
			return
		}
		if c.want == 1 {
			c.rep = rep
		} else {
			c.replies = append(c.replies, rep.v)
		}
		c.got++
		if c.fill && s.cache != nil {
			// A GetCached miss: its GET is cached once its PTTL is read,
			// unless an invalidation came between the two.
			switch c.got {
			case 2:
				c.fillGen = s.cache.generation(c.fillKey)
			case 3:
				var v string
				missing := false
				switch x := c.replies[1].(type) {
				case string:
					v = x
				case nil:
					missing = true
				default:
					// An error, or not a string: nothing to cache.
					c.fill = false
				}
				if pttl, ok := c.replies[2].(int64); ok && c.fill {
					s.cache.fill(c.fillKey, c.fillGen, v, missing, pttl)
				}
			}
		}
		complete := c.got == c.want
		if complete {
			s.answered++
			s.queue[s.head] = nil
			s.head++
			if s.head == len(s.queue) {
				s.queue, s.head = s.queue[:0], 0
			}
		}
		s.mu.Unlock()
		if complete {
			<-s.slots
			c.answer()
		}
	}
}

// stop ends the connection with err, failing every call still waiting.
func (s *shared) stop(err error) {
	s.mu.Lock()
	if s.err == nil {
		var e *ConnError
		if !errors.As(err, &e) && !errors.Is(err, ErrProtocol) && !errors.Is(err, ErrClosed) {
			err = &ConnError{Err: err}
		}
		s.err = err
		s.dead.Store(true)
	}
	err = s.err
	queue := s.queue[s.head:]
	s.queue, s.head = nil, 0
	s.mu.Unlock()
	if s.cache != nil {
		// The server's tracking of what was read here is gone with it.
		s.cache.clear()
	}
	s.once.Do(func() {
		close(s.quit)
		s.conn.Close(context.Background())
	})
	for _, c := range queue {
		c.err = err
		<-s.slots
		c.answer()
	}
}

// withdraw takes out a call whose caller gave up before it was written,
// so that it is never sent, and reports whether it did.
func (s *shared) withdraw(c *call) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.err != nil || c.gen != s.gen {
		return false
	}
	// Still in the buffer: cut its commands out, and move up those of the
	// calls after it, which are at the end of the queue.
	i := len(s.queue) - 1
	for s.queue[i] != c {
		i--
	}
	n := c.end - c.start
	s.buf.cut(c.start, c.end)
	for _, after := range s.queue[i+1:] {
		after.start -= n
		after.end -= n
	}
	copy(s.queue[i:], s.queue[i+1:])
	s.queue[len(s.queue)-1] = nil
	s.queue = s.queue[:len(s.queue)-1]
	<-s.slots
	return true
}

// oldest reports whether c is the oldest call the connection waits on, and
// how many calls it has answered.
func (s *shared) oldest(c *call) (bool, uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.err == nil && s.head < len(s.queue) && s.queue[s.head] == c, s.answered
}

// watch closes the connection if it answers nothing in stallGrace after it
// had answered answered: the caller of its oldest call gave up on it, and
// the server is stuck, or the connection is, as a pooled connection is
// closed when its caller gives up.
func (s *shared) watch(answered uint64) {
	time.AfterFunc(stallGrace, func() {
		s.mu.Lock()
		stuck := s.err == nil && s.answered == answered
		s.mu.Unlock()
		if stuck {
			s.stop(&ConnError{Err: fmt.Errorf("no reply in %v", stallGrace)})
		}
	})
}

// dedicated reports whether a command must have a connection to itself:
// one that blocks, or changes the connection's state, or its replies.
func dedicated(cmd []any) bool {
	switch name := cmd[0].(type) {
	case string:
		return dedicatedName(name)
	case []byte:
		return dedicatedName(string(name))
	}
	return true
}

func dedicatedName(name string) bool {
	if len(name) > 16 {
		return true
	}
	var buf [16]byte
	up := buf[:len(name)]
	for i := range len(name) {
		ch := name[i]
		if 'a' <= ch && ch <= 'z' {
			ch -= 'a' - 'A'
		}
		up[i] = ch
	}
	switch string(up) {
	case "BLPOP", "BRPOP", "BRPOPLPUSH", "BLMOVE", "BLMPOP", "BZPOPMIN", "BZPOPMAX", "BZMPOP",
		"XREAD", "XREADGROUP", "WAIT", "WAITAOF",
		"SUBSCRIBE", "PSUBSCRIBE", "SSUBSCRIBE", "UNSUBSCRIBE", "PUNSUBSCRIBE", "SUNSUBSCRIBE",
		"MONITOR", "SYNC", "PSYNC", "MULTI", "EXEC", "DISCARD", "WATCH", "UNWATCH",
		"SELECT", "AUTH", "HELLO", "QUIT", "RESET", "CLIENT", "READONLY", "READWRITE", "ASKING":
		return true
	}
	return false
}
