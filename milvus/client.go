// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package milvus

import (
	"context"
	"crypto/tls"
	"encoding/base64"
	"errors"
	"fmt"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/gsoultan/caduceus/internal/grpcx"
	pw "github.com/gsoultan/caduceus/internal/protowire"
)

// DefaultPort is Milvus's gRPC port.
const DefaultPort = "19530"

const service = "/milvus.proto.milvus.MilvusService/"

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold a password or a token.
var ErrInvalidConnString = errors.New("milvus: invalid connection string")

// Config is how a Client reaches Milvus.
type Config struct {
	// Address is the server's gRPC host:port.
	Address string
	// User and Password log in when Milvus has authentication on.
	User     string
	Password string
	// Token, if set, logs in in place of a user and password, such as a
	// Zilliz Cloud API key or user:password.
	Token string
	// Database is the database to use; empty means default.
	Database string
	// TLS, if set, connects over TLS; otherwise HTTP/2 in plain text.
	TLS *tls.Config
	// Timeout, if positive, bounds each call that has no earlier deadline.
	Timeout time.Duration
	// MaxRecvSize bounds a response; zero means 64 MiB.
	MaxRecvSize int
}

// ParseConfig parses a connection string:
//
//	milvus://user:password@host:19530/database?tls=true&timeout=10s
//
// The port is the gRPC port, 19530 by default. milvuss:// is TLS. The
// options are token, tls (true, or insecure to skip checking the
// certificate) and timeout (a Go duration or seconds).
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as milvus://", ErrInvalidConnString)
	}
	c := &Config{}
	switch strings.ToLower(scheme) {
	case "milvus", "grpc", "http":
	case "milvuss", "grpcs", "https":
		c.TLS = &tls.Config{}
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	authority, path, _ := strings.Cut(rest, "/")
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, _ := strings.Cut(authority[:at], ":")
		var err error
		if c.User, err = url.PathUnescape(user); err != nil {
			return nil, fmt.Errorf("%w: the user is not escaped properly", ErrInvalidConnString)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, fmt.Errorf("%w: the password is not escaped properly", ErrInvalidConnString)
		}
		authority = authority[at+1:]
	}
	if authority == "" || strings.ContainsAny(authority, ", ") {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	if path = strings.Trim(path, "/"); path != "" {
		if strings.Contains(path, "/") {
			return nil, fmt.Errorf("%w: the path is /database", ErrInvalidConnString)
		}
		c.Database, _ = url.PathUnescape(path)
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		host, port = strings.Trim(authority, "[]"), DefaultPort
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 || host == "" {
		return nil, fmt.Errorf("%w: invalid host or port", ErrInvalidConnString)
	}
	c.Address = net.JoinHostPort(host, port)
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		switch key {
		case "token":
			c.Token = v
		case "db_name", "database":
			c.Database = v
		case "tls":
			switch v {
			case "true", "1":
				c.TLS = &tls.Config{}
			case "insecure":
				c.TLS = &tls.Config{InsecureSkipVerify: true}
			case "false", "0":
				c.TLS = nil
			default:
				return nil, fmt.Errorf("%w: invalid tls", ErrInvalidConnString)
			}
		case "timeout":
			if n, err := strconv.Atoi(v); err == nil && n >= 0 {
				c.Timeout = time.Duration(n) * time.Second
			} else if c.Timeout, err = time.ParseDuration(v); err != nil || c.Timeout < 0 {
				return nil, fmt.Errorf("%w: invalid timeout", ErrInvalidConnString)
			}
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
		}
	}
	if c.TLS != nil && c.TLS.ServerName == "" {
		c.TLS.ServerName = host
	}
	return c, nil
}

// Client talks to Milvus over its gRPC API. It is safe for concurrent use.
type Client struct {
	config Config
	rpc    *grpcx.Client
}

// NewClient makes a client. It connects on the first call.
func NewClient(config Config) (*Client, error) {
	if config.Address == "" {
		return nil, fmt.Errorf("%w: no address", ErrInvalidConnString)
	}
	header := http.Header{}
	switch {
	case config.Token != "":
		header.Set("Authorization", base64.StdEncoding.EncodeToString([]byte(config.Token)))
	case config.User != "":
		header.Set("Authorization", base64.StdEncoding.EncodeToString([]byte(config.User+":"+config.Password)))
	}
	if config.Database != "" {
		header.Set("Dbname", config.Database)
	}
	return &Client{config: config, rpc: grpcx.New(grpcx.Config{
		Address: config.Address, TLS: config.TLS, Header: header, MaxRecvSize: config.MaxRecvSize,
	})}, nil
}

// Connect parses connString with ParseConfig, makes a client and checks the
// server is there and the login works.
func Connect(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(*config)
	if err != nil {
		return nil, err
	}
	if _, err := c.ListCollections(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Close closes the client's idle connections.
func (c *Client) Close() { c.rpc.Close() }

// Error is a call Milvus refused: its error code, as Milvus 2.3 and later
// number them, the legacy error code, and its reason. A call that failed
// in gRPC itself has a GRPCCode instead.
type Error struct {
	Code      int32
	ErrorCode int32
	Reason    string
	Retriable bool
	GRPCCode  int
}

func (e *Error) Error() string {
	if e.GRPCCode != 0 {
		return "milvus: " + grpcx.CodeName(e.GRPCCode) + ": " + e.Reason
	}
	return fmt.Sprintf("milvus: %s (code %d)", e.Reason, e.Code)
}

// IsNotFound reports whether err is a collection, partition, index or
// database that does not exist.
func IsNotFound(err error) bool {
	var e *Error
	if !errors.As(err, &e) {
		return false
	}
	switch e.Code {
	case 100, 200, 700, 800:
		// collection, partition, index, database not found
		return true
	}
	return e.ErrorCode == 4 || e.ErrorCode == 25 || e.GRPCCode == grpcx.NotFound
}

// statusError reads a common.Status, returning the error it holds.
func statusError(b []byte) error {
	e := &Error{}
	err := pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			e.ErrorCode = int32(f.Varint)
		case 2:
			e.Reason = f.String()
		case 3:
			e.Code = int32(f.Varint)
		case 4:
			e.Retriable = f.Bool()
		}
		return nil
	})
	if err != nil {
		return err
	}
	if e.Code == 0 && e.ErrorCode == 0 {
		return nil
	}
	if e.Reason == "" {
		e.Reason = "unknown error"
	}
	return e
}

// call sends one request. read, if set, gets the response's fields after
// its status, at field 1, is checked; whole, if true, means the response
// is itself a common.Status.
func (c *Client) call(ctx context.Context, method string, fill func(e *pw.Encoder) error, read func(pw.Field) error) error {
	return c.invoke(ctx, method, fill, false, read)
}

func (c *Client) callStatus(ctx context.Context, method string, fill func(e *pw.Encoder) error) error {
	return c.invoke(ctx, method, fill, true, nil)
}

func (c *Client) invoke(ctx context.Context, method string, fill func(e *pw.Encoder) error, whole bool, read func(pw.Field) error) error {
	var e pw.Encoder
	if fill != nil {
		if err := fill(&e); err != nil {
			return err
		}
	}
	if c.config.Timeout > 0 {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, c.config.Timeout)
			defer cancel()
		}
	}
	resp, err := c.rpc.Invoke(ctx, service+method, e.Buf)
	if err != nil {
		var s *grpcx.Status
		if errors.As(err, &s) {
			return &Error{GRPCCode: s.Code, Reason: s.Message}
		}
		return err
	}
	if whole {
		if err := statusError(resp); err != nil {
			if errors.Is(err, pw.ErrMalformed) {
				return fmt.Errorf("milvus: reading the response of %s: %w", method, err)
			}
			return err
		}
		return nil
	}
	var status error
	err = pw.Each(resp, func(f pw.Field) error {
		if f.Num == 1 && f.Wire == pw.Bytes {
			status = statusError(f.Bytes)
			return nil
		}
		if read != nil {
			return read(f)
		}
		return nil
	})
	if status != nil {
		if errors.Is(status, pw.ErrMalformed) {
			return fmt.Errorf("milvus: reading the response of %s: %w", method, status)
		}
		return status
	}
	if err != nil {
		return fmt.Errorf("milvus: reading the response of %s: %w", method, err)
	}
	return nil
}

// Version is the server's version, such as v2.5.4.
func (c *Client) Version(ctx context.Context) (string, error) {
	var v string
	err := c.call(ctx, "GetVersion", nil, func(f pw.Field) error {
		if f.Num == 2 {
			v = f.String()
		}
		return nil
	})
	return v, err
}

func kv(e *pw.Encoder, field int, key, value string) {
	e.Message(field, func(m *pw.Encoder) {
		m.String(1, key)
		m.String(2, value)
	})
}

func readKV(b []byte) (key, value string, err error) {
	err = pw.Each(b, func(f pw.Field) error {
		switch f.Num {
		case 1:
			key = f.String()
		case 2:
			value = f.String()
		}
		return nil
	})
	return
}

// db writes the request's db_name, at field 2 in most requests.
func (c *Client) db(e *pw.Encoder, field int) {
	if c.config.Database != "" {
		e.String(field, c.config.Database)
	}
}
