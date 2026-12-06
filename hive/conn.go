// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package hive

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/thrift"
)

// ErrClosed is a connection or client used after Close, or a connection
// that a failure closed.
var ErrClosed = errors.New("hive: closed")

// ConnError is a failure to reach the server or to talk to it.
type ConnError struct {
	Op  string
	Err error
}

func (e *ConnError) Error() string { return "hive: " + e.Op + ": " + e.Err.Error() }
func (e *ConnError) Unwrap() error { return e.Err }

// AuthError is a login the server refused.
type AuthError struct {
	Message string
}

func (e *AuthError) Error() string {
	if e.Message == "" {
		return "hive: the server refused the login"
	}
	return "hive: the server refused the login: " + e.Message
}

// Error is an error the server reported, such as a statement that does
// not compile or fails as it runs.
type Error struct {
	// SQLState is the SQL state, such as 42000, if the server gave one.
	SQLState string
	// Code is the server's error code, such as Hive's 10001 for a table
	// that does not exist.
	Code int32
	// Message is the server's message, trimmed to 4,000 bytes.
	Message string
}

func (e *Error) Error() string {
	var b strings.Builder
	b.WriteString("hive: ")
	if e.Message == "" {
		b.WriteString("the server reported an error")
	} else {
		b.WriteString(e.Message)
	}
	if e.SQLState != "" || e.Code != 0 {
		fmt.Fprintf(&b, " (SQLSTATE %s, code %d)", e.SQLState, e.Code)
	}
	return b.String()
}

func trim(s string) string {
	const limit = 4000
	if len(s) > limit {
		cut := limit
		for cut > 0 && s[cut]&0xc0 == 0x80 {
			cut--
		}
		s = s[:cut] + "…"
	}
	return s
}

// TStatusCode
const (
	statusSuccess         = 0
	statusSuccessWithInfo = 1
	statusStillExecuting  = 2
	statusError           = 3
	statusInvalidHandle   = 4
)

// TOperationState
const (
	stateInitialized = 0
	stateRunning     = 1
	stateFinished    = 2
	stateCanceled    = 3
	stateClosed      = 4
	stateError       = 5
	stateUnknown     = 6
	statePending     = 7
	stateTimedOut    = 8
)

// protocolV8 is HIVE_CLI_SERVICE_PROTOCOL_V8, which every server since
// Hive 1.2 and every Spark Thrift Server takes, with results by column.
const (
	protocolV6 = 5
	protocolV8 = 7
)

// status checks a TStatus.
func status(s thrift.Fields) error {
	if s == nil {
		return fmt.Errorf("%w: a reply without a status", thrift.ErrProtocol)
	}
	code, _ := s.Int(1)
	switch code {
	case statusSuccess, statusSuccessWithInfo, statusStillExecuting:
		return nil
	}
	e := &Error{SQLState: s.Str(3), Message: trim(strings.TrimSpace(s.Str(5)))}
	if n, ok := s.Int(4); ok {
		e.Code = int32(n)
	}
	if e.Message == "" && code == statusInvalidHandle {
		e.Message = "invalid handle"
	}
	return e
}

// handle is a THandleIdentifier.
type handle struct {
	guid, secret []byte
}

func readHandle(f thrift.Fields) (handle, error) {
	if f == nil || len(f.Bytes(1)) == 0 {
		return handle{}, fmt.Errorf("%w: a reply without a handle", thrift.ErrProtocol)
	}
	return handle{guid: f.Bytes(1), secret: f.Bytes(2)}, nil
}

func (h handle) write(w *thrift.Writer) {
	w.Field(thrift.String, 1)
	w.Binary(h.guid)
	w.Field(thrift.String, 2)
	w.Binary(h.secret)
	w.FieldStop()
}

// operation is a TOperationHandle.
type operation struct {
	id        handle
	typ       int32
	hasResult bool
	modified  *float64
}

func readOperation(f thrift.Fields) (operation, error) {
	if f == nil {
		return operation{}, fmt.Errorf("%w: a reply without an operation handle", thrift.ErrProtocol)
	}
	id, err := readHandle(f.Struct(1))
	if err != nil {
		return operation{}, err
	}
	typ, _ := f.Int(2)
	op := operation{id: id, typ: int32(typ), hasResult: f.Bool(3)}
	if v, ok := f[4].(float64); ok {
		op.modified = &v
	}
	return op, nil
}

func (o *operation) write(w *thrift.Writer) {
	w.Field(thrift.Struct, 1)
	o.id.write(w)
	w.Field(thrift.I32, 2)
	w.I32(o.typ)
	w.Field(thrift.Bool, 3)
	w.Bool(o.hasResult)
	if o.modified != nil {
		w.Field(thrift.Double, 4)
		w.Double(*o.modified)
	}
	w.FieldStop()
}

// Conn is one session on HiveServer2 or the Spark Thrift Server. It is not
// safe for concurrent use; Client is.
type Conn struct {
	config   *Config
	t        transport
	session  handle
	protocol int64
	seq      int32
	w        thrift.Writer
	// busy is the open Rows, which a call on the same session would
	// otherwise interleave with.
	busy *Rows
}

// Connect opens a connection and a session.
func Connect(ctx context.Context, config *Config) (*Conn, error) {
	if config == nil || config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	timeout := config.ConnectTimeout
	if timeout == 0 {
		timeout = defaultConnectTimeout
	}
	if timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	c := &Conn{config: config}
	if config.HTTP {
		t, err := newHTTPTransport(config)
		if err != nil {
			return nil, err
		}
		c.t = t
	} else {
		t, err := dialSocket(ctx, config)
		if err != nil {
			return nil, err
		}
		c.t = t
	}
	if err := c.openSession(ctx); err != nil {
		c.t.close()
		return nil, err
	}
	return c, nil
}

func (c *Config) maxMessageSize() int64 {
	if c.MaxMessageSize > 0 {
		return c.MaxMessageSize
	}
	return defaultMaxMessageSize
}

func (c *Config) fetchSize() int64 {
	if c.FetchSize > 0 {
		return int64(c.FetchSize)
	}
	return defaultFetchSize
}

// call makes one call: req writes the request struct's fields, and the
// result is the reply's success struct, its status checked.
func (c *Conn) call(ctx context.Context, method string, req func(w *thrift.Writer)) (thrift.Fields, error) {
	c.seq++
	seq := c.seq
	w := &c.w
	w.B = w.B[:0]
	w.MessageBegin(method, thrift.Call, seq)
	w.Field(thrift.Struct, 1)
	req(w)
	w.FieldStop()
	var result thrift.Fields
	err := c.t.call(ctx, w.B, func(r *thrift.Reader) error {
		s, err := r.Reply(method, seq)
		result = s
		return err
	})
	if cap(w.B) > 1<<20 {
		w.B = nil
	}
	if err != nil {
		return nil, err
	}
	resp := result.Struct(0)
	if resp == nil {
		return nil, fmt.Errorf("%w: %s replied without a result", thrift.ErrProtocol, method)
	}
	if err := status(resp.Struct(1)); err != nil {
		return nil, err
	}
	return resp, nil
}

func (c *Conn) openSession(ctx context.Context) error {
	conf := map[string]string{}
	if c.config.Database != "" {
		conf["use:database"] = c.config.Database
	}
	for k, v := range c.config.Settings {
		conf["set:hiveconf:"+k] = v
	}
	resp, err := c.call(ctx, "OpenSession", func(w *thrift.Writer) {
		w.Field(thrift.I32, 1)
		w.I32(protocolV8)
		if c.config.Auth != AuthNoSASL {
			w.Field(thrift.String, 2)
			w.String(c.config.user())
			w.Field(thrift.String, 3)
			w.String(c.config.password())
		}
		if len(conf) > 0 {
			w.Field(thrift.Map, 4)
			w.StringMap(conf)
		}
		w.FieldStop()
	})
	if err != nil {
		return err
	}
	p, _ := resp.Int(2)
	if p < protocolV6 {
		return fmt.Errorf("hive: the server speaks protocol version %d, before results by column (version 6)", p+1)
	}
	sh := resp.Struct(3)
	if sh == nil {
		return fmt.Errorf("%w: OpenSession replied without a session", thrift.ErrProtocol)
	}
	h, err := readHandle(sh.Struct(1))
	if err != nil {
		return err
	}
	c.session, c.protocol = h, p
	return nil
}

func (c *Conn) writeSession(w *thrift.Writer) {
	w.Field(thrift.Struct, 1)
	w.Field(thrift.Struct, 1)
	c.session.write(w)
	w.FieldStop()
}

// Close closes the session and the connection.
func (c *Conn) Close(ctx context.Context) error {
	if c.busy != nil {
		c.busy.Close()
	}
	if c.t.broken() == nil {
		ctx, cancel := context.WithTimeout(ctx, 5*time.Second)
		_, _ = c.call(ctx, "CloseSession", func(w *thrift.Writer) {
			c.writeSession(w)
			w.FieldStop()
		})
		cancel()
	}
	return c.t.close()
}

func (c *Conn) check() error {
	if c.busy != nil {
		return errors.New("hive: rows left open")
	}
	return c.t.check()
}

// TGetInfoType
const (
	infoDBMSName = 17
	infoDBMSVer  = 18
)

func (c *Conn) info(ctx context.Context, typ int32) (string, error) {
	if err := c.ready(); err != nil {
		return "", err
	}
	resp, err := c.call(ctx, "GetInfo", func(w *thrift.Writer) {
		c.writeSession(w)
		w.Field(thrift.I32, 2)
		w.I32(typ)
		w.FieldStop()
	})
	if err != nil {
		return "", err
	}
	return resp.Struct(2).Str(1), nil
}

// Ping checks that the session is still open.
func (c *Conn) Ping(ctx context.Context) error {
	_, err := c.info(ctx, infoDBMSName)
	return err
}

// Version is the server's name and version, such as "Apache Hive 4.0.1".
func (c *Conn) Version(ctx context.Context) (string, error) {
	name, err := c.info(ctx, infoDBMSName)
	if err != nil {
		return "", err
	}
	ver, err := c.info(ctx, infoDBMSVer)
	if err != nil {
		return "", err
	}
	return strings.TrimSpace(name + " " + ver), nil
}

// ErrBusy is a call on a connection whose rows are still open.
var ErrBusy = errors.New("hive: the connection's rows are still open")

func (c *Conn) ready() error {
	if c.busy != nil {
		return ErrBusy
	}
	return c.t.broken()
}
