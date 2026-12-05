// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package trino

import (
	"bytes"
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Client runs queries on a Trino or Presto coordinator over its HTTP client
// protocol. It is safe for concurrent use. Session changes a query makes,
// such as SET SESSION or USE, are kept for the client's later queries.
type Client struct {
	config  *Config
	http    *http.Client
	prefix  string
	auth    string
	base    *url.URL
	maxBody int64

	mu       sync.Mutex
	catalog  string
	schema   string
	session  map[string]string
	roles    map[string]string
	prepared map[string]string
	txID     string
}

// ErrResponseTooLarge is a response past Config.MaxResponseSize.
var ErrResponseTooLarge = errors.New("trino: response too large")

// NewClient makes a client. It sends nothing; Ping finds a coordinator that
// is not there.
func NewClient(config *Config) (*Client, error) {
	if config == nil || config.URL == "" {
		return nil, fmt.Errorf("%w: no URL", ErrInvalidConnString)
	}
	config = config.Copy()
	base, err := url.Parse(strings.TrimSuffix(config.URL, "/"))
	if err != nil || (base.Scheme != "http" && base.Scheme != "https") || base.Host == "" || base.User != nil {
		return nil, fmt.Errorf("%w: invalid URL", ErrInvalidConnString)
	}
	if config.User == "" {
		return nil, fmt.Errorf("%w: Trino needs a user", ErrInvalidConnString)
	}
	c := &Client{config: config, base: base, prefix: "X-Trino-", maxBody: config.MaxResponseSize, session: map[string]string{}, roles: map[string]string{}, prepared: map[string]string{}}
	if config.Presto {
		c.prefix = "X-Presto-"
	}
	if c.maxBody <= 0 {
		c.maxBody = 64 << 20
	}
	switch {
	case config.AccessToken != "":
		c.auth = "Bearer " + config.AccessToken
	case config.Password != "":
		if base.Scheme != "https" {
			return nil, fmt.Errorf("%w: a password needs https, which Trino requires for it", ErrInvalidConnString)
		}
		c.auth = "Basic " + base64.StdEncoding.EncodeToString([]byte(config.User+":"+config.Password))
	}
	c.catalog, c.schema = config.Catalog, config.Schema
	for k, v := range config.Session {
		c.session[k] = v
	}
	transport := config.Transport
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = config.TLS
		transport = t
	}
	c.http = &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		// A redirect must not take the credentials to another host.
		if req.URL.Host != base.Host {
			return http.ErrUseLastResponse
		}
		return nil
	}}
	return c, nil
}

// Connect parses connString with ParseConfig and makes a client.
func Connect(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(config)
	if err != nil {
		return nil, err
	}
	if err := c.Ping(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

// Close closes the client's idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Ping asks the coordinator whether it is up and has finished starting.
func (c *Client) Ping(ctx context.Context) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, c.base.String()+"/v1/info", nil)
	if err != nil {
		return err
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return &ConnError{Err: unwrapURLError(err)}
	}
	defer resp.Body.Close()
	var info struct {
		Starting bool `json:"starting"`
	}
	body, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	if resp.StatusCode != http.StatusOK {
		return &ConnError{Err: fmt.Errorf("HTTP %s", resp.Status)}
	}
	if json.Unmarshal(body, &info) == nil && info.Starting {
		return &ConnError{Err: errors.New("the coordinator is still starting")}
	}
	return nil
}

// Catalog and Schema are where unqualified names resolve now, after any
// USE.
func (c *Client) Catalog() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.catalog
}

// Schema is the current schema.
func (c *Client) Schema() string {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.schema
}

// SessionProperty is the value of a session property set on the client, by
// Config or by SET SESSION.
func (c *Client) SessionProperty(name string) (string, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	v, ok := c.session[name]
	return v, ok
}

func unwrapURLError(err error) error {
	var u *url.Error
	if errors.As(err, &u) {
		return u.Err
	}
	return err
}

// ConnError is a request that got no answer from the coordinator.
type ConnError struct{ Err error }

func (e *ConnError) Error() string { return "trino: " + e.Err.Error() }

func (e *ConnError) Unwrap() error { return e.Err }

// Error is a query that failed: Trino's error name, such as
// TABLE_NOT_FOUND, its code and type (USER_ERROR, INTERNAL_ERROR,
// INSUFFICIENT_RESOURCES or EXTERNAL), and where in the query, if it says.
type Error struct {
	QueryID   string
	Message   string
	ErrorCode int
	ErrorName string
	ErrorType string
	Line      int
	Column    int
}

func (e *Error) Error() string {
	s := "trino: " + e.ErrorName + ": " + e.Message
	if e.Line > 0 {
		s += fmt.Sprintf(" (line %d, column %d)", e.Line, e.Column)
	}
	return s
}

// header sets the protocol headers for a new query.
func (c *Client) header(h http.Header, prepared map[string]string) {
	p := c.prefix
	h.Set(p+"User", c.config.User)
	if c.config.Source != "" {
		h.Set(p+"Source", c.config.Source)
	} else {
		h.Set(p+"Source", "caduceus")
	}
	if len(c.config.ClientTags) > 0 {
		h.Set(p+"Client-Tags", strings.Join(c.config.ClientTags, ","))
	}
	if c.config.TimeZone != "" {
		h.Set(p+"Time-Zone", c.config.TimeZone)
	}
	// Without this, Trino rounds times and timestamps to milliseconds and
	// leaves their precision out of their types.
	h.Set(p+"Client-Capabilities", "PARAMETRIC_DATETIME")
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.catalog != "" {
		h.Set(p+"Catalog", c.catalog)
	}
	if c.schema != "" {
		h.Set(p+"Schema", c.schema)
	}
	for k, v := range c.session {
		h.Add(p+"Session", k+"="+url.QueryEscape(v))
	}
	for k, v := range c.roles {
		h.Add(p+"Role", k+"="+url.QueryEscape(v))
	}
	for k, v := range c.prepared {
		h.Add(p+"Prepared-Statement", url.QueryEscape(k)+"="+url.QueryEscape(v))
	}
	for k, v := range prepared {
		h.Add(p+"Prepared-Statement", url.QueryEscape(k)+"="+url.QueryEscape(v))
	}
	if c.txID != "" {
		h.Set(p+"Transaction-Id", c.txID)
	} else {
		h.Set(p+"Transaction-Id", "NONE")
	}
}

// absorb applies the session changes a response carries.
func (c *Client) absorb(h http.Header) {
	p := c.prefix
	c.mu.Lock()
	defer c.mu.Unlock()
	if v := h.Get(p + "Set-Catalog"); v != "" {
		c.catalog = v
	}
	if v := h.Get(p + "Set-Schema"); v != "" {
		c.schema = v
	}
	for _, v := range h.Values(p + "Set-Session") {
		if name, value, ok := strings.Cut(v, "="); ok {
			if decoded, err := url.QueryUnescape(value); err == nil {
				value = decoded
			}
			c.session[name] = value
		}
	}
	for _, v := range h.Values(p + "Clear-Session") {
		delete(c.session, v)
	}
	for _, v := range h.Values(p + "Set-Role") {
		if name, value, ok := strings.Cut(v, "="); ok {
			if decoded, err := url.QueryUnescape(value); err == nil {
				value = decoded
			}
			c.roles[name] = value
		}
	}
	for _, v := range h.Values(p + "Added-Prepare") {
		if name, value, ok := strings.Cut(v, "="); ok {
			n, _ := url.QueryUnescape(name)
			s, _ := url.QueryUnescape(value)
			c.prepared[n] = s
		}
	}
	for _, v := range h.Values(p + "Deallocated-Prepare") {
		n, _ := url.QueryUnescape(v)
		delete(c.prepared, n)
	}
	if v := h.Get(p + "Started-Transaction-Id"); v != "" {
		c.txID = v
	}
	if h.Get(p+"Clear-Transaction-Id") != "" {
		c.txID = ""
	}
}

// response is one page of the protocol's QueryResults.
type response struct {
	ID      string   `json:"id"`
	InfoURI string   `json:"infoUri"`
	NextURI string   `json:"nextUri"`
	Columns []Column `json:"columns"`
	// Data is kept as JSON and split row by row as Next reads it.
	Data  json.RawMessage `json:"data"`
	Stats struct {
		State string `json:"state"`
	} `json:"stats"`
	Error *struct {
		Message       string `json:"message"`
		ErrorCode     int    `json:"errorCode"`
		ErrorName     string `json:"errorName"`
		ErrorType     string `json:"errorType"`
		ErrorLocation *struct {
			LineNumber   int `json:"lineNumber"`
			ColumnNumber int `json:"columnNumber"`
		} `json:"errorLocation"`
	} `json:"error"`
	UpdateType  string `json:"updateType"`
	UpdateCount *int64 `json:"updateCount"`
}

// Column is a result column: its name and Trino type, such as
// varchar(10) or array(integer).
type Column struct {
	Name string `json:"name"`
	Type string `json:"type"`
}

// do sends one request of the protocol and decodes the page it answers,
// retrying a 502, 503 or 504, which the protocol says to retry.
func (c *Client) do(ctx context.Context, method, target string, body []byte, h http.Header) (*response, error) {
	delay := 50 * time.Millisecond
	for {
		pollCtx := ctx
		timeout := c.config.PollTimeout
		if timeout <= 0 {
			timeout = time.Minute
		}
		pollCtx, cancel := context.WithTimeout(pollCtx, timeout)
		var reader io.Reader
		if body != nil {
			reader = bytes.NewReader(body)
		}
		req, err := http.NewRequestWithContext(pollCtx, method, target, reader)
		if err != nil {
			cancel()
			return nil, err
		}
		for k, vs := range h {
			req.Header[k] = vs
		}
		req.Header.Set(c.prefix+"User", c.config.User)
		if c.auth != "" {
			req.Header.Set("Authorization", c.auth)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			cancel()
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, &ConnError{Err: unwrapURLError(err)}
		}
		data, readErr := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
		resp.Body.Close()
		cancel()
		if readErr != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			return nil, &ConnError{Err: readErr}
		}
		switch resp.StatusCode {
		case http.StatusOK:
		case http.StatusBadGateway, http.StatusServiceUnavailable, http.StatusGatewayTimeout:
			t := time.NewTimer(delay)
			select {
			case <-ctx.Done():
				t.Stop()
				return nil, ctx.Err()
			case <-t.C:
			}
			delay = min(delay*2, 2*time.Second)
			continue
		case http.StatusUnauthorized:
			return nil, &ConnError{Err: errors.New("HTTP 401: the coordinator refused the credentials")}
		default:
			msg := strings.TrimSpace(string(data))
			if len(msg) > 500 {
				msg = msg[:500]
			}
			return nil, &ConnError{Err: fmt.Errorf("HTTP %s: %s", resp.Status, msg)}
		}
		if int64(len(data)) > c.maxBody {
			return nil, ErrResponseTooLarge
		}
		c.absorb(resp.Header)
		out := &response{}
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return nil, fmt.Errorf("trino: decoding a response: %w", err)
		}
		return out, nil
	}
}

// next resolves a nextUri against the base, refusing one on another host,
// where the credentials must not go.
func (c *Client) next(uri string) (string, error) {
	u, err := c.base.Parse(uri)
	if err != nil {
		return "", fmt.Errorf("trino: the coordinator sent a bad nextUri")
	}
	if u.Host != c.base.Host && c.auth != "" {
		return "", fmt.Errorf("trino: the coordinator sent a nextUri on another host, %s", u.Host)
	}
	return u.String(), nil
}

func queryError(r *response) error {
	if r.Error == nil {
		return nil
	}
	e := &Error{QueryID: r.ID, Message: r.Error.Message, ErrorCode: r.Error.ErrorCode, ErrorName: r.Error.ErrorName, ErrorType: r.Error.ErrorType}
	if loc := r.Error.ErrorLocation; loc != nil {
		e.Line, e.Column = loc.LineNumber, loc.ColumnNumber
	}
	return e
}

// itoa is for the names of prepared statements.
func itoa(n uint64) string { return strconv.FormatUint(n, 10) }
