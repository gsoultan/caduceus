// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package druid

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
var ErrInvalidConnString = errors.New("druid: invalid connection string")

// ErrResponseTooLarge is a response past Config.MaxResponseSize.
var ErrResponseTooLarge = errors.New("druid: response too large")

// Config is how a Client reaches Druid: its router, or a broker for
// queries alone.
type Config struct {
	// URL is the router's base URL, such as http://localhost:8888.
	URL string
	// User and Password log in with HTTP basic authentication, which
	// Druid's basic security extension checks.
	User     string
	Password string
	// Context is the query context every SQL query is sent with, such as
	// sqlTimeZone or timeout; a query's own entries win.
	Context map[string]any
	// TLS is the TLS configuration for an https URL.
	TLS *tls.Config
	// Transport, if set, carries the requests in place of the client's
	// own.
	Transport http.RoundTripper
	// MaxResponseSize bounds a response that is read whole, which is every
	// response but the rows of a SQL query; zero means 64 MiB.
	MaxResponseSize int64
	// MaxRowSize bounds one row of a SQL query's results; zero means 16
	// MiB.
	MaxRowSize int
}

// ParseConfig parses a connection string:
//
//	druid://user:password@host:8888?sqlTimeZone=UTC
//
// druid:// is HTTP, on port 8888 by default; druids:// is HTTPS. The option
// tls (true, or insecure to skip checking the certificate) is the client's;
// every other option goes into the query context, numbers and booleans as
// such.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as druid://", ErrInvalidConnString)
	}
	c := &Config{}
	secure := false
	switch strings.ToLower(scheme) {
	case "druid", "http":
	case "druids", "https":
		secure = true
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	authority, query, _ := strings.Cut(rest, "?")
	authority = strings.TrimSuffix(authority, "/")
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
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		if key == "tls" {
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
			continue
		}
		if c.Context == nil {
			c.Context = map[string]any{}
		}
		c.Context[key] = contextValue(v)
	}
	host, port, err := net.SplitHostPort(authority)
	if err != nil {
		host, port = strings.Trim(authority, "[]"), "8888"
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

func contextValue(v string) any {
	switch v {
	case "true":
		return true
	case "false":
		return false
	}
	if n, err := strconv.ParseInt(v, 10, 64); err == nil {
		return n
	}
	return v
}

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

// Client talks to Druid over HTTP. It is safe for concurrent use.
type Client struct {
	config  Config
	base    *url.URL
	http    *http.Client
	auth    string
	maxBody int64
	maxRow  int
}

// NewClient makes a client. It sends nothing; Ping finds a server that is
// not there.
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
	c := &Client{config: config, base: base, maxBody: config.MaxResponseSize, maxRow: config.MaxRowSize}
	if c.maxBody <= 0 {
		c.maxBody = 64 << 20
	}
	if c.maxRow <= 0 {
		c.maxRow = 16 << 20
	}
	if config.User != "" {
		c.auth = "Basic " + base64.StdEncoding.EncodeToString([]byte(config.User+":"+config.Password))
	}
	c.http = &http.Client{Transport: transport, CheckRedirect: func(req *http.Request, via []*http.Request) error {
		// A redirect must not take the password to another host.
		if req.URL.Host != base.Host {
			return http.ErrUseLastResponse
		}
		return nil
	}}
	return c, nil
}

// Connect parses connString with ParseConfig, makes a client and checks
// that the server answers.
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

// Close closes the client's idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Error is a request Druid refused: the HTTP status, and Druid's error
// code, category and message, in whichever of its forms it sent.
type Error struct {
	Status   int
	Code     string
	Category string
	Class    string
	Message  string
}

func (e *Error) Error() string {
	code := e.Code
	if code == "" {
		code = e.Category
	}
	prefix := "druid: "
	if e.Status != 0 {
		// A task's failure has no HTTP status of its own.
		prefix = fmt.Sprintf("druid: HTTP %d: ", e.Status)
	}
	if code == "" {
		return prefix + e.Message
	}
	return prefix + code + ": " + e.Message
}

// ConnError is a request that got no answer.
type ConnError struct{ Err error }

func (e *ConnError) Error() string { return "druid: " + e.Err.Error() }

func (e *ConnError) Unwrap() error { return e.Err }

func responseError(status int, data []byte) error {
	e := &Error{Status: status}
	var body struct {
		// Druid 28 and later.
		ErrorCode    string `json:"errorCode"`
		Category     string `json:"category"`
		ErrorMessage string `json:"errorMessage"`
		// Earlier.
		Error      string `json:"error"`
		ErrorClass string `json:"errorClass"`
	}
	if json.Unmarshal(data, &body) == nil {
		e.Code, e.Category, e.Class = body.ErrorCode, body.Category, body.ErrorClass
		e.Message = body.ErrorMessage
		if e.Code == "" {
			e.Code = body.Error
		}
	}
	if e.Message == "" {
		e.Message = strings.TrimSpace(string(data))
		// Jetty's own error pages name the error in their title.
		if _, rest, ok := strings.Cut(e.Message, "<title>"); ok {
			if title, _, ok := strings.Cut(rest, "</title>"); ok {
				e.Message = strings.TrimSpace(title)
			}
		}
	}
	if len(e.Message) > 1000 {
		e.Message = e.Message[:1000]
	}
	return e
}

// send sends a request and returns the response, whose body is the
// caller's to close if the status is under 400; otherwise it is read into
// an *Error.
func (c *Client) send(ctx context.Context, method, path string, body any) (*http.Response, error) {
	var reader io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, fmt.Errorf("druid: encoding the request: %w", err)
		}
		reader = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.base.String()+path, reader)
	if err != nil {
		return nil, err
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	if c.auth != "" {
		req.Header.Set("Authorization", c.auth)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		var ue *url.Error
		if errors.As(err, &ue) {
			err = ue.Err
		}
		return nil, &ConnError{Err: err}
	}
	if resp.StatusCode >= 400 {
		defer resp.Body.Close()
		data, _ := io.ReadAll(io.LimitReader(resp.Body, 64<<10))
		return nil, responseError(resp.StatusCode, data)
	}
	return resp, nil
}

// do sends a request and decodes the JSON answer into out, if not nil.
func (c *Client) do(ctx context.Context, method, path string, body, out any) error {
	resp, err := c.send(ctx, method, path, body)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		if ctxErr := ctx.Err(); ctxErr != nil {
			return ctxErr
		}
		return &ConnError{Err: err}
	}
	if int64(len(data)) > c.maxBody {
		return ErrResponseTooLarge
	}
	if out != nil && len(bytes.TrimSpace(data)) > 0 {
		dec := json.NewDecoder(bytes.NewReader(data))
		dec.UseNumber()
		if err := dec.Decode(out); err != nil {
			return fmt.Errorf("druid: decoding the response: %w", err)
		}
	}
	return nil
}

// Ping asks whether the server is up.
func (c *Client) Ping(ctx context.Context) error {
	var ok bool
	if err := c.do(ctx, http.MethodGet, "/status/health", nil, &ok); err != nil {
		return err
	}
	if !ok {
		return &ConnError{Err: errors.New("the server says it is not healthy")}
	}
	return nil
}

// Version is the server's Druid version.
func (c *Client) Version(ctx context.Context) (string, error) {
	var status struct {
		Version string `json:"version"`
	}
	err := c.do(ctx, http.MethodGet, "/status", nil, &status)
	return status.Version, err
}

// Native runs a native JSON query, such as a timeseries or topN, and
// returns Druid's answer as it is.
func (c *Client) Native(ctx context.Context, query any) (json.RawMessage, error) {
	var out json.RawMessage
	err := c.do(ctx, http.MethodPost, "/druid/v2", query, &out)
	return out, err
}

// Datasources lists the datasources that have segments loaded.
func (c *Client) Datasources(ctx context.Context) ([]string, error) {
	var out []string
	err := c.do(ctx, http.MethodGet, "/druid/coordinator/v1/datasources", nil, &out)
	return out, err
}

// DropDatasource marks a datasource's segments unused, which unloads them;
// a kill task deletes them for good.
func (c *Client) DropDatasource(ctx context.Context, datasource string) error {
	return c.do(ctx, http.MethodDelete, "/druid/coordinator/v1/datasources/"+url.PathEscape(datasource), nil, nil)
}

// Task is an ingestion task's status: RUNNING, SUCCESS or FAILED, with why
// it failed.
type Task struct {
	ID       string
	Status   string
	Error    string
	Duration time.Duration
}

// SubmitSQLTask submits SQL-based ingestion, an INSERT or REPLACE that the
// multi-stage query engine runs as a task, and returns the task's id.
// params are the query's ? parameters.
func (c *Client) SubmitSQLTask(ctx context.Context, sql string, params ...any) (string, error) {
	body, err := c.sqlBody(sql, params, nil)
	if err != nil {
		return "", err
	}
	var out struct {
		TaskID string `json:"taskId"`
	}
	if err := c.do(ctx, http.MethodPost, "/druid/v2/sql/task", body, &out); err != nil {
		return "", err
	}
	return out.TaskID, nil
}

// TaskStatus is a task's status.
func (c *Client) TaskStatus(ctx context.Context, id string) (*Task, error) {
	var out struct {
		Status struct {
			ID         string      `json:"id"`
			Status     string      `json:"status"`
			StatusCode string      `json:"statusCode"`
			ErrorMsg   string      `json:"errorMsg"`
			Duration   json.Number `json:"duration"`
		} `json:"status"`
	}
	if err := c.do(ctx, http.MethodGet, "/druid/indexer/v1/task/"+url.PathEscape(id)+"/status", nil, &out); err != nil {
		return nil, err
	}
	t := &Task{ID: id, Status: out.Status.Status, Error: out.Status.ErrorMsg}
	if t.Status == "" {
		t.Status = out.Status.StatusCode
	}
	if ms, err := out.Status.Duration.Int64(); err == nil && ms > 0 {
		t.Duration = time.Duration(ms) * time.Millisecond
	}
	return t, nil
}

// WaitTask waits for a task to end, and returns an error if it failed.
func (c *Client) WaitTask(ctx context.Context, id string) (*Task, error) {
	delay := 200 * time.Millisecond
	for {
		t, err := c.TaskStatus(ctx, id)
		if err != nil {
			return nil, err
		}
		switch t.Status {
		case "SUCCESS":
			return t, nil
		case "FAILED":
			return t, &Error{Code: "TaskFailed", Message: t.Error}
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return t, ctx.Err()
		case <-timer.C:
		}
		delay = min(delay*2, 2*time.Second)
	}
}
