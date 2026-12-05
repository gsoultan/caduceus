// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package grpcx makes unary gRPC calls over net/http's HTTP/2, for the
// drivers whose servers speak gRPC: in plain text with prior knowledge
// (h2c), or over TLS. A request and its response are each one
// length-prefixed message, the status comes in the trailers, and a
// context's deadline is sent as grpc-timeout.
package grpcx

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"time"
)

// Status codes.
const (
	OK                 = 0
	Canceled           = 1
	Unknown            = 2
	InvalidArgument    = 3
	DeadlineExceeded   = 4
	NotFound           = 5
	AlreadyExists      = 6
	PermissionDenied   = 7
	ResourceExhausted  = 8
	FailedPrecondition = 9
	Aborted            = 10
	OutOfRange         = 11
	Unimplemented      = 12
	Internal           = 13
	Unavailable        = 14
	DataLoss           = 15
	Unauthenticated    = 16
)

var codeNames = [...]string{"OK", "Canceled", "Unknown", "InvalidArgument", "DeadlineExceeded", "NotFound", "AlreadyExists", "PermissionDenied", "ResourceExhausted", "FailedPrecondition", "Aborted", "OutOfRange", "Unimplemented", "Internal", "Unavailable", "DataLoss", "Unauthenticated"}

// CodeName is a status code's name.
func CodeName(code int) string {
	if code >= 0 && code < len(codeNames) {
		return codeNames[code]
	}
	return "Code(" + strconv.Itoa(code) + ")"
}

// Status is a call that ended with a status other than OK.
type Status struct {
	Code    int
	Message string
}

func (s *Status) Error() string { return CodeName(s.Code) + ": " + s.Message }

// ErrMessageTooLarge is a response message past the client's limit.
var ErrMessageTooLarge = errors.New("grpc: response message too large")

// Client calls one server.
type Client struct {
	base    string
	http    *http.Client
	header  http.Header
	maxRecv int
}

// Config is how a Client reaches its server.
type Config struct {
	// Address is the server's host:port.
	Address string
	// TLS, if set, connects over TLS; otherwise HTTP/2 in plain text.
	TLS *tls.Config
	// Header is sent with every call, such as an api-key.
	Header http.Header
	// MaxRecvSize bounds a response message; zero means 64 MiB.
	MaxRecvSize int
	// DialContext, if set, opens the TCP connection.
	DialContext func(ctx context.Context, network, address string) (net.Conn, error)
}

// New makes a client. It connects on the first call.
func New(config Config) *Client {
	t := &http.Transport{
		Proxy:               nil,
		ForceAttemptHTTP2:   true,
		TLSClientConfig:     config.TLS,
		MaxIdleConnsPerHost: 8,
		IdleConnTimeout:     90 * time.Second,
		DialContext:         config.DialContext,
	}
	if t.DialContext == nil {
		t.DialContext = (&net.Dialer{KeepAlive: 30 * time.Second}).DialContext
	}
	t.Protocols = new(http.Protocols)
	scheme := "https"
	if config.TLS == nil {
		scheme = "http"
		t.Protocols.SetUnencryptedHTTP2(true)
	} else {
		t.Protocols.SetHTTP2(true)
	}
	max := config.MaxRecvSize
	if max <= 0 {
		max = 64 << 20
	}
	return &Client{
		base:    scheme + "://" + config.Address,
		http:    &http.Client{Transport: t},
		header:  config.Header,
		maxRecv: max,
	}
}

// Close closes the client's idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Invoke calls method, such as /qdrant.Points/Search, with the encoded
// request, and returns the encoded response. A status other than OK is a
// *Status; a context that ended, the context's error.
func (c *Client) Invoke(ctx context.Context, method string, request []byte) ([]byte, error) {
	body := make([]byte, 5+len(request))
	binary.BigEndian.PutUint32(body[1:5], uint32(len(request)))
	copy(body[5:], request)
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.base+method, bytes.NewReader(body))
	if err != nil {
		return nil, err
	}
	for k, vs := range c.header {
		req.Header[k] = vs
	}
	req.Header.Set("Content-Type", "application/grpc")
	req.Header.Set("Te", "trailers")
	if d, ok := ctx.Deadline(); ok {
		req.Header.Set("Grpc-Timeout", timeout(time.Until(d)))
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		var u *url.Error
		if errors.As(err, &u) {
			err = u.Err
		}
		return nil, &Status{Code: Unavailable, Message: err.Error()}
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		// A proxy or a server that is not gRPC.
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4096))
		code := Unknown
		switch resp.StatusCode {
		case 400:
			code = Internal
		case 401:
			code = Unauthenticated
		case 403:
			code = PermissionDenied
		case 404:
			code = Unimplemented
		case 429, 502, 503, 504:
			code = Unavailable
		}
		return nil, &Status{Code: code, Message: "HTTP " + resp.Status}
	}
	// A Trailers-Only response carries the status in its headers.
	if s := status(resp.Header); s != nil {
		return nil, s
	}
	msg, readErr := c.readMessage(resp.Body)
	if readErr == nil {
		// Read to the end, so the trailers arrive.
		_, readErr = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
	}
	if readErr != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if errors.Is(readErr, ErrMessageTooLarge) {
			return nil, readErr
		}
		return nil, &Status{Code: Unavailable, Message: readErr.Error()}
	}
	if s := status(resp.Trailer); s != nil {
		return nil, s
	}
	if resp.Trailer.Get("Grpc-Status") == "" {
		return nil, &Status{Code: Internal, Message: "the server sent no grpc-status"}
	}
	if msg == nil {
		return nil, &Status{Code: Internal, Message: "the server sent no response message"}
	}
	return msg, nil
}

func (c *Client) readMessage(r io.Reader) ([]byte, error) {
	var prefix [5]byte
	if _, err := io.ReadFull(r, prefix[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, nil
		}
		return nil, err
	}
	if prefix[0] != 0 {
		return nil, fmt.Errorf("grpc: a compressed message, which was not asked for")
	}
	n := binary.BigEndian.Uint32(prefix[1:])
	if int64(n) > int64(c.maxRecv) {
		return nil, fmt.Errorf("%w: %d bytes", ErrMessageTooLarge, n)
	}
	// Grow as the data arrives rather than trusting the prefix, so a
	// broken or hostile server cannot make one 5-byte frame cost maxRecv.
	msg := make([]byte, 0, min(int(n), 1<<20))
	for len(msg) < int(n) {
		if len(msg) == cap(msg) {
			msg = slices.Grow(msg, min(int(n)-len(msg), cap(msg)))
		}
		m, err := r.Read(msg[len(msg):min(int(n), cap(msg))])
		msg = msg[:len(msg)+m]
		if err != nil {
			if len(msg) == int(n) {
				break
			}
			if errors.Is(err, io.EOF) {
				err = io.ErrUnexpectedEOF
			}
			return nil, err
		}
	}
	return msg, nil
}

func status(h http.Header) *Status {
	v := h.Get("Grpc-Status")
	if v == "" || v == "0" {
		return nil
	}
	code, err := strconv.Atoi(v)
	if err != nil {
		code = Unknown
	}
	msg := h.Get("Grpc-Message")
	if decoded, err := url.PathUnescape(msg); err == nil {
		msg = decoded
	}
	return &Status{Code: code, Message: msg}
}

// timeout formats a duration as grpc-timeout: at most eight digits and a
// unit.
func timeout(d time.Duration) string {
	if d <= 0 {
		return "1n"
	}
	units := []struct {
		unit string
		size time.Duration
	}{{"n", time.Nanosecond}, {"u", time.Microsecond}, {"m", time.Millisecond}, {"S", time.Second}, {"M", time.Minute}, {"H", time.Hour}}
	for _, u := range units {
		if v := (d + u.size - 1) / u.size; v < 1e8 {
			return strconv.FormatInt(int64(v), 10) + u.unit
		}
	}
	return "99999999H"
}

// Retryable reports whether a call failed in a way that sending it again
// may fix: the server was unavailable.
func Retryable(err error) bool {
	var s *Status
	return errors.As(err, &s) && s.Code == Unavailable
}
