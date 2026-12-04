// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package qdrant

import (
	"context"
	"crypto/tls"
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

// DefaultPort is Qdrant's gRPC port.
const DefaultPort = "6334"

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold an API key.
var ErrInvalidConnString = errors.New("qdrant: invalid connection string")

// Config is how a Client reaches Qdrant.
type Config struct {
	// Address is the server's gRPC host:port.
	Address string
	// APIKey, if set, is sent with every call.
	APIKey string
	// TLS, if set, connects over TLS; otherwise HTTP/2 in plain text.
	TLS *tls.Config
	// Timeout, if positive, bounds each call that has no earlier deadline.
	Timeout time.Duration
	// MaxRecvSize bounds a response; zero means 64 MiB.
	MaxRecvSize int
}

// ParseConfig parses a connection string:
//
//	qdrant://host:6334?api_key=secret&tls=true&timeout=10s
//
// The port is the gRPC port, 6334 by default. qdrants:// is TLS. The options
// are api_key, tls (true, or insecure to skip checking the certificate) and
// timeout (a Go duration or seconds).
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as qdrant://", ErrInvalidConnString)
	}
	c := &Config{}
	switch strings.ToLower(scheme) {
	case "qdrant", "grpc":
	case "qdrants", "grpcs":
		c.TLS = &tls.Config{}
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	authority, query, _ := strings.Cut(rest, "?")
	authority = strings.TrimSuffix(authority, "/")
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		// An API key may come as the user part: qdrant://key@host.
		key, err := url.PathUnescape(authority[:at])
		if err != nil {
			return nil, fmt.Errorf("%w: the API key is not escaped properly", ErrInvalidConnString)
		}
		c.APIKey, authority = key, authority[at+1:]
	}
	if authority == "" || strings.ContainsAny(authority, "/,") {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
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
		case "api_key":
			c.APIKey = v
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

// Client talks to Qdrant over its gRPC API. It is safe for concurrent use.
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
	if config.APIKey != "" {
		header.Set("Api-Key", config.APIKey)
	}
	return &Client{config: config, rpc: grpcx.New(grpcx.Config{
		Address: config.Address, TLS: config.TLS, Header: header, MaxRecvSize: config.MaxRecvSize,
	})}, nil
}

// Connect parses connString with ParseConfig, makes a client and checks the
// server is there.
func Connect(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(*config)
	if err != nil {
		return nil, err
	}
	if _, err := c.Health(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Close closes the client's idle connections.
func (c *Client) Close() { c.rpc.Close() }

// Error is a call Qdrant refused or could not answer: a gRPC status code,
// such as NotFound or InvalidArgument, and the server's message.
type Error struct {
	Code    int
	Message string
}

func (e *Error) Error() string {
	return "qdrant: " + grpcx.CodeName(e.Code) + ": " + e.Message
}

// CodeName is the status code's name.
func (e *Error) CodeName() string { return grpcx.CodeName(e.Code) }

// Status codes worth telling apart.
const (
	CodeInvalidArgument  = grpcx.InvalidArgument
	CodeNotFound         = grpcx.NotFound
	CodeAlreadyExists    = grpcx.AlreadyExists
	CodePermissionDenied = grpcx.PermissionDenied
	CodeUnavailable      = grpcx.Unavailable
	CodeUnauthenticated  = grpcx.Unauthenticated
)

// IsNotFound reports whether err is a missing collection or point.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Code == CodeNotFound
}

// call invokes method with the request fill writes, and hands the response
// to read.
func (c *Client) call(ctx context.Context, method string, fill func(e *pw.Encoder) error, read func([]byte) error) error {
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
	resp, err := c.rpc.Invoke(ctx, method, e.Buf)
	if err != nil {
		var s *grpcx.Status
		if errors.As(err, &s) {
			return &Error{Code: s.Code, Message: s.Message}
		}
		return err
	}
	if read == nil {
		return nil
	}
	if err := read(resp); err != nil {
		return fmt.Errorf("qdrant: reading the response of %s: %w", method, err)
	}
	return nil
}

// Health asks the server for its version.
func (c *Client) Health(ctx context.Context) (version string, err error) {
	err = c.call(ctx, "/qdrant.Qdrant/HealthCheck", nil, func(b []byte) error {
		return pw.Each(b, func(f pw.Field) error {
			if f.Num == 2 {
				version = f.String()
			}
			return nil
		})
	})
	return version, err
}
