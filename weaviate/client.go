// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package weaviate

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold an API key.
var ErrInvalidConnString = errors.New("weaviate: invalid connection string")

// ErrResponseTooLarge is a response past Config.MaxResponseSize.
var ErrResponseTooLarge = errors.New("weaviate: response too large")

// Config is how a Client reaches Weaviate.
type Config struct {
	// URL is the server's REST base URL, such as http://localhost:8080.
	URL string
	// APIKey, if set, is sent as a bearer token.
	APIKey string
	// Header is sent with every request, such as the X-OpenAI-Api-Key a
	// vectorizer module needs.
	Header http.Header
	// TLS is the TLS configuration for an https URL.
	TLS *tls.Config
	// Transport, if set, carries the requests in place of the client's
	// own.
	Transport http.RoundTripper
	// Timeout, if positive, bounds each request that has no earlier
	// deadline.
	Timeout time.Duration
	// MaxResponseSize bounds one response; zero means 64 MiB.
	MaxResponseSize int64
}

// ParseConfig parses a connection string:
//
//	weaviate://api-key@host:8080?timeout=10s
//
// weaviate:// is HTTP, on port 8080 by default; weaviates:// is HTTPS, on
// port 443. The options are api_key (or the user part), tls (true, or
// insecure to skip checking the certificate) and timeout.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as weaviate://", ErrInvalidConnString)
	}
	c := &Config{}
	secure := false
	switch strings.ToLower(scheme) {
	case "weaviate", "http":
	case "weaviates", "https":
		secure = true
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	authority, query, _ := strings.Cut(rest, "?")
	authority = strings.TrimSuffix(authority, "/")
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		key, err := url.PathUnescape(authority[:at])
		if err != nil {
			return nil, fmt.Errorf("%w: the API key is not escaped properly", ErrInvalidConnString)
		}
		c.APIKey, authority = key, authority[at+1:]
	}
	if authority == "" || strings.ContainsAny(authority, "/, ") {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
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
				secure = true
			case "insecure":
				secure = true
				c.TLS = &tls.Config{InsecureSkipVerify: true}
			case "false", "0":
				secure = false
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
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		host, port = strings.Trim(authority, "[]"), "8080"
		if secure {
			port = "443"
		}
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 || !validHost(host) {
		return nil, fmt.Errorf("%w: invalid host or port", ErrInvalidConnString)
	}
	s := "http"
	if secure {
		s = "https"
	}
	c.URL = s + "://" + net.JoinHostPort(host, port)
	if u, err := url.Parse(c.URL); err != nil || u.Host == "" {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	return c, nil
}

// validHost is a host name or an IP address, with nothing a URL would
// read as something else.
func validHost(host string) bool {
	if host == "" {
		return false
	}
	for i := range len(host) {
		b := host[i]
		if !(b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || b >= '0' && b <= '9' || b == '.' || b == '-' || b == '_' || b == ':') {
			return false
		}
	}
	return true
}

// Client talks to Weaviate over its REST and GraphQL API. It is safe for
// concurrent use.
type Client struct {
	config  Config
	base    *url.URL
	http    *http.Client
	header  http.Header
	maxBody int64
}

// NewClient makes a client. It sends nothing; Ping finds a server that is
// not there.
func NewClient(config Config) (*Client, error) {
	base, err := url.Parse(strings.TrimSuffix(config.URL, "/"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil {
		return nil, fmt.Errorf("%w: invalid URL", ErrInvalidConnString)
	}
	header := config.Header.Clone()
	if header == nil {
		header = http.Header{}
	}
	if config.APIKey != "" {
		header.Set("Authorization", "Bearer "+config.APIKey)
	}
	transport := config.Transport
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = config.TLS
		transport = t
	}
	c := &Client{config: config, base: base, header: header, maxBody: config.MaxResponseSize}
	if c.maxBody <= 0 {
		c.maxBody = 64 << 20
	}
	c.http = &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		// A redirect must not take the API key to another host.
		if req.URL.Host != base.Host {
			return http.ErrUseLastResponse
		}
		return nil
	}}
	return c, nil
}

// Connect parses connString with ParseConfig, makes a client and checks
// that the server is ready.
func Connect(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(*config)
	if err != nil {
		return nil, err
	}
	if _, err := c.Meta(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Close closes the client's idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Error is a request Weaviate refused: the HTTP status and its messages.
type Error struct {
	Status   int
	Messages []string
}

func (e *Error) Error() string {
	if len(e.Messages) == 0 {
		return fmt.Sprintf("weaviate: HTTP %d", e.Status)
	}
	return fmt.Sprintf("weaviate: HTTP %d: %s", e.Status, strings.Join(e.Messages, "; "))
}

// IsNotFound reports whether err is a class or object that does not
// exist.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

// ConnError is a request that got no answer.
type ConnError struct{ Err error }

func (e *ConnError) Error() string { return "weaviate: " + e.Err.Error() }

func (e *ConnError) Unwrap() error { return e.Err }

// do sends a request and decodes its JSON answer into out, if not nil. A
// status of 400 or more is an *Error.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body, out any) error {
	_, err := c.request(ctx, method, path, query, body, out)
	return err
}

func (c *Client) request(ctx context.Context, method, path string, query url.Values, body, out any) (int, error) {
	if c.config.Timeout > 0 {
		if _, ok := ctx.Deadline(); !ok {
			var cancel context.CancelFunc
			ctx, cancel = context.WithTimeout(ctx, c.config.Timeout)
			defer cancel()
		}
	}
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return 0, fmt.Errorf("weaviate: encoding the request: %w", err)
		}
		reader = bytes.NewReader(b)
	}
	u := c.base.String() + path
	if len(query) > 0 {
		u += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, u, reader)
	if err != nil {
		return 0, err
	}
	for k, vs := range c.header {
		req.Header[k] = vs
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return 0, &ConnError{Err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return 0, ctxErr
		}
		return 0, &ConnError{Err: err}
	}
	if int64(len(data)) > c.maxBody {
		return resp.StatusCode, ErrResponseTooLarge
	}
	if resp.StatusCode >= 400 {
		return resp.StatusCode, responseError(resp.StatusCode, data)
	}
	if out != nil && len(data) > 0 && resp.StatusCode != http.StatusNoContent {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return resp.StatusCode, fmt.Errorf("weaviate: decoding the response: %w", err)
		}
	}
	return resp.StatusCode, nil
}

func responseError(status int, data []byte) error {
	e := &Error{Status: status}
	var body struct {
		Error []struct {
			Message string `json:"message"`
		} `json:"error"`
		Message string `json:"message"`
	}
	if json.Unmarshal(data, &body) == nil {
		for _, m := range body.Error {
			e.Messages = append(e.Messages, m.Message)
		}
		if body.Message != "" {
			e.Messages = append(e.Messages, body.Message)
		}
	}
	if len(e.Messages) == 0 {
		if msg := strings.TrimSpace(string(data)); msg != "" {
			if len(msg) > 500 {
				msg = msg[:500]
			}
			e.Messages = []string{msg}
		}
	}
	return e
}

// Meta is the server's version and modules.
type Meta struct {
	Version  string         `json:"version"`
	Hostname string         `json:"hostname"`
	Modules  map[string]any `json:"modules"`
}

// Meta returns the server's version and modules.
func (c *Client) Meta(ctx context.Context) (*Meta, error) {
	m := &Meta{}
	if err := c.do(ctx, http.MethodGet, "/v1/meta", nil, nil, m); err != nil {
		return nil, err
	}
	return m, nil
}

// Ping reports whether the server is ready to serve.
func (c *Client) Ping(ctx context.Context) error {
	return c.do(ctx, http.MethodGet, "/v1/.well-known/ready", nil, nil, nil)
}

// name checks a class or property name, which goes into paths and GraphQL
// unquoted: a letter or underscore, then letters, digits and underscores.
func name(kind, s string) error {
	if s == "" {
		return fmt.Errorf("weaviate: empty %s name", kind)
	}
	for i := range len(s) {
		b := s[i]
		if b == '_' || b >= 'a' && b <= 'z' || b >= 'A' && b <= 'Z' || i > 0 && b >= '0' && b <= '9' {
			continue
		}
		return fmt.Errorf("weaviate: %q is not a valid %s name", s, kind)
	}
	return nil
}

// uuid checks an object id, which goes into paths.
func uuid(id string) error {
	if len(id) != 36 {
		return fmt.Errorf("weaviate: %q is not a UUID", id)
	}
	for i := range len(id) {
		switch i {
		case 8, 13, 18, 23:
			if id[i] != '-' {
				return fmt.Errorf("weaviate: %q is not a UUID", id)
			}
		default:
			b := id[i]
			if !(b >= '0' && b <= '9' || b >= 'a' && b <= 'f' || b >= 'A' && b <= 'F') {
				return fmt.Errorf("weaviate: %q is not a UUID", id)
			}
		}
	}
	return nil
}
