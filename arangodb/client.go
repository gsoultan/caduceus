// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package arangodb

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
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
// quotes the string, which may hold a password.
var ErrInvalidConnString = errors.New("arangodb: invalid connection string")

// Config is how to reach ArangoDB.
type Config struct {
	// URL is the server's base URL, such as http://localhost:8529.
	URL string
	// User and Password log in with basic authentication.
	User     string
	Password string
	// Database is the database requests go to; _system if empty.
	Database string
	// BatchSize is how many results a query's batch holds; zero leaves
	// the server's default of 1,000.
	BatchSize int
	// TLS configures HTTPS, if Transport is nil.
	TLS *tls.Config
	// Transport, if set, sends the requests.
	Transport http.RoundTripper
	// MaxResponseSize bounds a response body; zero means 64 MiB.
	MaxResponseSize int64
}

// ParseConfig parses a connection string:
//
//	arangodb://user:password@host:8529/database?batch_size=500
//
// arangodbs:// is HTTPS; http:// and https:// URLs work too. The options
// are batch_size, max_response_size and tls (insecure to skip checking the
// certificate). The port is 8529 if left out.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as arangodb://", ErrInvalidConnString)
	}
	c := &Config{}
	httpScheme := "http"
	switch strings.ToLower(scheme) {
	case "arangodb", "http":
	case "arangodbs", "https":
		httpScheme = "https"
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
	db, err := url.PathUnescape(strings.Trim(path, "/"))
	if err != nil || strings.Contains(db, "/") {
		return nil, fmt.Errorf("%w: the path is the database", ErrInvalidConnString)
	}
	c.Database = db
	host, port := authority, "8529"
	if h, p, err := net.SplitHostPort(authority); err == nil {
		host, port = h, p
	} else if strings.HasPrefix(authority, "[") && strings.HasSuffix(authority, "]") {
		host = authority[1 : len(authority)-1]
	}
	if !validHost(host) {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	if n, err := strconv.Atoi(port); err != nil || n <= 0 || n > 65535 {
		return nil, fmt.Errorf("%w: invalid port", ErrInvalidConnString)
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		switch key {
		case "batch_size":
			n, err := strconv.Atoi(v)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%w: invalid batch_size", ErrInvalidConnString)
			}
			c.BatchSize = n
		case "max_response_size":
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n <= 0 {
				return nil, fmt.Errorf("%w: invalid max_response_size", ErrInvalidConnString)
			}
			c.MaxResponseSize = n
		case "tls":
			switch v {
			case "insecure":
				httpScheme = "https"
				c.TLS = &tls.Config{InsecureSkipVerify: true}
			case "true", "1":
				httpScheme = "https"
			default:
				return nil, fmt.Errorf("%w: invalid tls", ErrInvalidConnString)
			}
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
		}
	}
	u := &url.URL{Scheme: httpScheme, Host: net.JoinHostPort(host, port)}
	if _, err := url.Parse(u.String()); err != nil {
		return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
	}
	c.URL = u.String()
	return c, nil
}

func validHost(h string) bool {
	if h == "" {
		return false
	}
	for _, r := range h {
		switch {
		case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z', r >= '0' && r <= '9':
		case r == '.', r == '-', r == '_', r == ':', r == '%':
		default:
			return false
		}
	}
	if ip, _, _ := strings.Cut(h, "%"); strings.Contains(h, ":") && net.ParseIP(ip) == nil {
		return false
	}
	return true
}

// Client sends requests to one database, and is safe for concurrent use.
type Client struct {
	config Config
	base   *url.URL
	http   *http.Client
	auth   string
	max    int64
}

// NewClient makes a client.
func NewClient(config Config) (*Client, error) {
	base, err := url.Parse(strings.TrimSuffix(config.URL, "/"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil {
		return nil, fmt.Errorf("%w: invalid URL", ErrInvalidConnString)
	}
	transport := config.Transport
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = config.TLS
		transport = t
	}
	if config.Database == "" {
		config.Database = "_system"
	}
	c := &Client{config: config, base: base, max: config.MaxResponseSize}
	if c.max <= 0 {
		c.max = 64 << 20
	}
	if config.User != "" || config.Password != "" {
		c.auth = "Basic " + base64.StdEncoding.EncodeToString([]byte(config.User+":"+config.Password))
	}
	c.http = &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		// A redirect must not take the password to another host.
		if req.URL.Host != base.Host {
			return http.ErrUseLastResponse
		}
		if len(via) >= 5 {
			return errors.New("too many redirects")
		}
		return nil
	}}
	return c, nil
}

// Connect parses connString with ParseConfig, makes a client and checks
// that the server answers and takes the login.
func Connect(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(*config)
	if err != nil {
		return nil, err
	}
	if err := c.Ping(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Close closes idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Database is the database the client's requests go to.
func (c *Client) Database() string { return c.config.Database }

// Use returns a client for another database, sharing this one's
// connections.
func (c *Client) Use(database string) *Client {
	d := *c
	d.config.Database = database
	if database == "" {
		d.config.Database = "_system"
	}
	return &d
}

// Error is an error ArangoDB reported.
type Error struct {
	// Status is the HTTP status.
	Status int
	// Num is ArangoDB's error number, such as 1202 for a document that
	// does not exist or 1210 for a unique constraint violated.
	Num int
	// Message is the server's message, trimmed to 4,000 bytes.
	Message string
}

func (e *Error) Error() string {
	if e.Num != 0 {
		return fmt.Sprintf("arangodb: HTTP %d: %s (error %d)", e.Status, e.Message, e.Num)
	}
	return fmt.Sprintf("arangodb: HTTP %d: %s", e.Status, e.Message)
}

// IsNotFound reports whether err is a missing document, collection,
// database, graph or cursor.
func IsNotFound(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

// IsConflict reports whether err is a unique constraint violated, or a
// write that conflicted with another.
func IsConflict(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusConflict
}

// IsPreconditionFailed reports whether err is a revision that did not
// match.
func IsPreconditionFailed(err error) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == http.StatusPreconditionFailed
}

// ConnError is a request that got no answer.
type ConnError struct{ Err error }

func (e *ConnError) Error() string { return "arangodb: " + e.Err.Error() }
func (e *ConnError) Unwrap() error { return e.Err }

// ErrTooLarge is a response over MaxResponseSize.
var ErrTooLarge = errors.New("arangodb: response too large")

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

// path joins escaped segments under the database.
func (c *Client) path(segments ...string) string {
	var b strings.Builder
	b.WriteString("/_db/")
	b.WriteString(url.PathEscape(c.config.Database))
	for _, s := range segments {
		b.WriteByte('/')
		b.WriteString(s)
	}
	return b.String()
}

// do sends a request and decodes a successful response's JSON into out,
// if out is not nil.
func (c *Client) do(ctx context.Context, method, path string, query url.Values, body any, header http.Header, out any) (http.Header, error) {
	var rd io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("arangodb: %w", err)
		}
		rd = bytes.NewReader(b)
	}
	u := *c.base
	u.Path = ""
	u.RawPath = ""
	u.Opaque = ""
	target := u.String() + path
	if len(query) > 0 {
		target += "?" + query.Encode()
	}
	req, err := http.NewRequestWithContext(ctx, method, target, rd)
	if err != nil {
		return nil, fmt.Errorf("arangodb: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	for k, vs := range header {
		req.Header[k] = vs
	}
	if c.auth != "" {
		req.Header.Set("Authorization", c.auth)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, &ConnError{Err: err}
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.max+1))
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, &ConnError{Err: err}
	}
	if int64(len(data)) > c.max {
		return nil, fmt.Errorf("%w: over %d bytes", ErrTooLarge, c.max)
	}
	if resp.StatusCode >= 300 {
		return nil, responseError(resp.StatusCode, data)
	}
	if out != nil {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return nil, fmt.Errorf("arangodb: a response that does not decode: %w", err)
		}
	}
	return resp.Header, nil
}

func responseError(status int, data []byte) error {
	e := &Error{Status: status}
	var body struct {
		ErrorNum     int    `json:"errorNum"`
		ErrorMessage string `json:"errorMessage"`
	}
	if json.Unmarshal(data, &body) == nil && (body.ErrorNum != 0 || body.ErrorMessage != "") {
		e.Num, e.Message = body.ErrorNum, trim(body.ErrorMessage)
		return e
	}
	msg := strings.TrimSpace(string(data))
	if msg == "" {
		msg = http.StatusText(status)
	}
	e.Message = trim(msg)
	return e
}

// Ping checks that the server answers and takes the login.
func (c *Client) Ping(ctx context.Context) error {
	_, err := c.Version(ctx)
	return err
}

// Version is the server's version, such as 3.12.4.
func (c *Client) Version(ctx context.Context) (string, error) {
	var v struct {
		Version string `json:"version"`
	}
	_, err := c.do(ctx, http.MethodGet, c.path("_api", "version"), nil, nil, nil, &v)
	return v.Version, err
}

// timeout is a duration in seconds, as ArangoDB takes them.
func seconds(d time.Duration) float64 { return d.Seconds() }
