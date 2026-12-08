// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"bufio"
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"runtime"
	"strings"
	"sync/atomic"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"

	"github.com/gsoultan/caduceus/internal/sockio"
)

// minWireVersion is MongoDB 4.2, the oldest server caduceus speaks to:
// every command it sends is OP_MSG with sessions and transactions.
const minWireVersion = 8

var requestIDs atomic.Int32

// conn is one connection to one server.
type conn struct {
	netConn net.Conn
	reader  *bufio.Reader
	address string
	config  *Config
	watcher watcher

	desc      description
	zlib      bool
	writeBuf  []byte
	closed    atomic.Bool
	createdAt time.Time
	// generation is the pool generation the connection was opened in; a
	// failover clears the pool by moving on to the next one.
	generation uint64
}

// dial opens and logs in a connection. A monitor's connection is never
// logged in and never compresses.
func dial(ctx context.Context, address string, config *Config, monitor bool) (*conn, error) {
	if _, ok := ctx.Deadline(); !ok {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, config.connectTimeout())
		defer cancel()
	}
	network := "tcp"
	if strings.HasSuffix(address, ".sock") {
		network = "unix"
	}
	dialer := net.Dialer{KeepAlive: 120 * time.Second}
	nc, err := dialer.DialContext(ctx, network, address)
	if err != nil {
		return nil, &NetworkError{Address: address, Err: err}
	}
	nc = sockio.Wrap(nc)
	if config.TLS != nil {
		cfg := config.TLS.Clone()
		if cfg.ServerName == "" || config.srvHost != "" {
			host, _, _ := net.SplitHostPort(address)
			cfg.ServerName = host
		}
		tc := tls.Client(nc, cfg)
		if err := tc.HandshakeContext(ctx); err != nil {
			_ = nc.Close()
			return nil, &NetworkError{Address: address, Err: err}
		}
		nc = tc
	}
	c := &conn{netConn: nc, reader: bufio.NewReaderSize(nc, 32<<10), address: address, config: config, createdAt: time.Now()}
	if err := c.handshake(ctx, monitor); err != nil {
		_ = nc.Close()
		return nil, err
	}
	return c, nil
}

func (c *conn) handshake(ctx context.Context, monitor bool) error {
	cmd := bson.D{{Key: "hello", Value: int32(1)}, {Key: "helloOk", Value: true}}
	if c.config.LoadBalanced {
		cmd = append(cmd, bson.E{Key: "loadBalanced", Value: true})
	}
	client := bson.D{
		{Key: "driver", Value: bson.D{{Key: "name", Value: "caduceus"}, {Key: "version", Value: Version}}},
		{Key: "os", Value: bson.D{{Key: "type", Value: runtime.GOOS}, {Key: "architecture", Value: runtime.GOARCH}}},
		{Key: "platform", Value: runtime.Version()},
	}
	if c.config.AppName != "" {
		client = append(bson.D{{Key: "application", Value: bson.D{{Key: "name", Value: c.config.AppName}}}}, client...)
	}
	cmd = append(cmd, bson.E{Key: "client", Value: client})
	if !monitor && len(c.config.Compressors) > 0 {
		cmd = append(cmd, bson.E{Key: "compression", Value: c.config.Compressors})
	}
	auth := c.config.Auth
	if !monitor && auth != nil && auth.Username != "" && auth.Mechanism == "" {
		cmd = append(cmd, bson.E{Key: "saslSupportedMechs", Value: auth.Source + "." + auth.Username})
	}
	cmd = append(cmd, bson.E{Key: "$db", Value: "admin"})
	start := time.Now()
	r, err := c.command(ctx, cmd, nil)
	if err != nil {
		var ce *CommandError
		if !errors.As(err, &ce) || ce.Code != 59 {
			return err
		}
		// Before 4.4.2 there is no hello.
		cmd[0] = bson.E{Key: "isMaster", Value: int32(1)}
		if r, err = c.command(ctx, cmd, nil); err != nil {
			return err
		}
	}
	c.desc = parseDescription(c.address, r, time.Since(start))
	if c.desc.maxWire < minWireVersion {
		return fmt.Errorf("mongo: %s speaks wire version %d; caduceus needs MongoDB 4.2 or later", c.address, c.desc.maxWire)
	}
	if arr, ok := r.Lookup("compression").Document(); ok {
		elems, _ := arr.Elements()
		for _, e := range elems {
			if s, _ := e.Value.StringValue(); s == "zlib" {
				c.zlib = true
			}
		}
	}
	if !monitor && auth != nil && (auth.Username != "" || auth.Mechanism == "MONGODB-X509") {
		if err := c.authenticate(ctx, r); err != nil {
			return err
		}
	}
	return nil
}

// command sends one command and reads its reply. cmd is a D or a Raw that
// already carries $db; seqs are document sequences sent beside it.
func (c *conn) command(ctx context.Context, cmd any, seqs []sequence) (bson.Raw, error) {
	body, err := bson.AppendDocument(c.writeBuf[:0], cmd)
	if err != nil {
		return nil, err
	}
	c.writeBuf = body
	return c.roundTrip(ctx, body, seqs, 0)
}

// roundTrip sends an encoded command body and reads its reply.
func (c *conn) roundTrip(ctx context.Context, body []byte, seqs []sequence, flags uint32) (bson.Raw, error) {
	if c.closed.Load() {
		return nil, &NetworkError{Address: c.address, Err: net.ErrClosed}
	}
	name := commandName(body)
	reqID := requestIDs.Add(1)
	msg := appendMsg(make([]byte, 0, len(body)+64), reqID, flags, body, seqs)
	if c.zlib && !uncompressible[name] {
		compressed, err := compressMsg(msg, c.config.ZlibLevel)
		if err != nil {
			return nil, err
		}
		msg = compressed
	}
	tctx, cancel := ctx, context.CancelFunc(func() {})
	if _, ok := ctx.Deadline(); !ok && c.config.SocketTimeout > 0 {
		tctx, cancel = context.WithTimeout(ctx, c.config.SocketTimeout)
	}
	defer cancel()
	if err := c.watcher.start(tctx, c.netConn); err != nil {
		return nil, err
	}
	defer c.watcher.finish(c.netConn)
	if _, err := c.netConn.Write(msg); err != nil {
		return nil, c.fail(err)
	}
	if flags&flagMoreToCome != 0 {
		return nil, nil
	}
	return c.readReply(reqID)
}

// readReply reads the reply to reqID.
func (c *conn) readReply(reqID int32) (bson.Raw, error) {
	// A buffer of its own for every reply, never one kept on the
	// connection: the reply outlives the exchange, as a cursor's batch or a
	// document being decoded, while the connection goes back to the pool at
	// once, and its next reply, read into a shared buffer, would overwrite
	// this one under its reader.
	buf, err := readMessage(c.reader, nil, c.config.maxMessage())
	if err != nil {
		return nil, c.fail(err)
	}
	rep, err := parseReply(buf, c.config.maxMessage())
	if err != nil {
		_ = c.close()
		return nil, err
	}
	if reqID != 0 && rep.responseTo != reqID {
		_ = c.close()
		return nil, fmt.Errorf("%w: reply to %d, expected %d", ErrProtocol, rep.responseTo, reqID)
	}
	if err := commandError(rep.body); err != nil {
		var ce *CommandError
		if errors.As(err, &ce) {
			return rep.body, err
		}
	}
	return rep.body, nil
}

func (c *conn) fail(err error) error {
	if werr := c.watcher.err(); werr != nil {
		err = errors.Join(werr, err)
	}
	_ = c.close()
	return &NetworkError{Address: c.address, Err: err}
}

func (c *conn) close() error {
	if c.closed.Swap(true) {
		return nil
	}
	return c.netConn.Close()
}

// commandName is the first key of an encoded command.
func commandName(body []byte) string {
	if len(body) < 6 {
		return ""
	}
	b := body[5:]
	for i, ch := range b {
		if ch == 0 {
			return string(b[:i])
		}
	}
	return ""
}

// Version is caduceus's MongoDB driver version, sent to the server.
const Version = "0.1.0"

// Close closes the connection; it is what the pool calls.
func (c *conn) Close(context.Context) error { return c.close() }
