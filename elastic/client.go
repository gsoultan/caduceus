// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"bytes"
	"compress/gzip"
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
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

// DefaultMaxResponseSize bounds a response body when Config's
// MaxResponseSize is zero.
const DefaultMaxResponseSize = 256 << 20

// DefaultDeadTimeout is how long a node that failed is passed over before
// it is tried again.
const DefaultDeadTimeout = 30 * time.Second

// Config is how a Client reaches the cluster.
type Config struct {
	// Addresses are the nodes' base URLs, such as https://es1:9200. Requests
	// go to each in turn; one that fails to answer is passed over for
	// DeadTimeout.
	Addresses []string

	// Username and Password log in with HTTP basic authentication.
	Username string
	Password string
	// APIKey, if set, authenticates with an Elasticsearch API key, the
	// base64 of id:key as the server hands it out, in place of a user.
	APIKey string
	// BearerToken, if set, authenticates with a bearer token.
	BearerToken string

	// TLS is the TLS configuration for https addresses.
	TLS *tls.Config
	// Header is sent with every request.
	Header http.Header
	// CompressRequestBody gzips request bodies of more than a kilobyte.
	CompressRequestBody bool

	// MaxResponseSize bounds a response body; zero means
	// DefaultMaxResponseSize.
	MaxResponseSize int64
	// DeadTimeout is how long a node that failed is passed over; zero
	// means DefaultDeadTimeout.
	DeadTimeout time.Duration
	// Transport, if set, carries the requests in place of the client's
	// own http.Transport; TLS is then the transport's to set.
	Transport http.RoundTripper
}

// ErrInvalidConnString is a connection string that does not parse. It never
// quotes the string, which may hold a password.
var ErrInvalidConnString = errors.New("elastic: invalid connection string")

// ErrNoNodes is a Client with no addresses.
var ErrNoNodes = errors.New("elastic: no node addresses")

// ParseConfig parses a connection string: one or more node URLs separated
// by commas, the credentials in the first,
//
//	https://elastic:secret@es1:9200,es2:9200,es3:9200?compress=true
//
// The schemes http and https are as they are; elasticsearch, elastic and
// opensearch mean http, and with an s on the end (elasticsearchs), https.
// The options are compress (true to gzip request bodies), api_key,
// insecure (true to skip checking the server's certificate) and
// server_name.
func ParseConfig(connString string) (*Config, error) {
	scheme, rest, ok := strings.Cut(connString, "://")
	if !ok {
		return nil, fmt.Errorf("%w: it needs a scheme, such as https://", ErrInvalidConnString)
	}
	switch strings.ToLower(scheme) {
	case "http", "elasticsearch", "elastic", "opensearch":
		scheme = "http"
	case "https", "elasticsearchs", "elastics", "opensearchs":
		scheme = "https"
	default:
		return nil, fmt.Errorf("%w: unknown scheme", ErrInvalidConnString)
	}
	rest, query, _ := strings.Cut(rest, "?")
	authority, path, _ := strings.Cut(rest, "/")
	if path != "" {
		path = "/" + strings.TrimSuffix(path, "/")
	}
	c := &Config{}
	if at := strings.LastIndexByte(authority, '@'); at >= 0 {
		user, pass, _ := strings.Cut(authority[:at], ":")
		var err error
		if c.Username, err = url.PathUnescape(user); err != nil {
			return nil, fmt.Errorf("%w: the user is not escaped properly", ErrInvalidConnString)
		}
		if c.Password, err = url.PathUnescape(pass); err != nil {
			return nil, fmt.Errorf("%w: the password is not escaped properly", ErrInvalidConnString)
		}
		authority = authority[at+1:]
	}
	for host := range strings.SplitSeq(authority, ",") {
		host = strings.TrimSpace(host)
		if host == "" || strings.ContainsAny(host, "/ @") {
			return nil, fmt.Errorf("%w: invalid host", ErrInvalidConnString)
		}
		if _, _, err := net.SplitHostPort(host); err != nil {
			host = net.JoinHostPort(strings.Trim(host, "[]"), "9200")
		}
		c.Addresses = append(c.Addresses, scheme+"://"+host+path)
	}
	if len(c.Addresses) == 0 {
		return nil, fmt.Errorf("%w: it names no host", ErrInvalidConnString)
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid options", ErrInvalidConnString)
	}
	for key, vs := range values {
		v := vs[len(vs)-1]
		switch key {
		case "compress":
			c.CompressRequestBody = v == "true" || v == "1"
		case "api_key":
			c.APIKey = v
		case "insecure":
			if v == "true" || v == "1" {
				if c.TLS == nil {
					c.TLS = &tls.Config{}
				}
				c.TLS.InsecureSkipVerify = true
			}
		case "server_name":
			if c.TLS == nil {
				c.TLS = &tls.Config{}
			}
			c.TLS.ServerName = v
		default:
			return nil, fmt.Errorf("%w: unknown option %q", ErrInvalidConnString, key)
		}
	}
	return c, nil
}

// Client talks to an Elasticsearch or OpenSearch cluster over its REST API.
// It is safe for concurrent use.
type Client struct {
	config  Config
	http    *http.Client
	nodes   []*node
	next    atomic.Uint32
	auth    string
	maxBody int64
	dead    time.Duration

	infoOnce sync.Once
	info     Info
	infoErr  error
}

type node struct {
	url       *url.URL
	base      string
	deadUntil atomic.Int64 // unix nanoseconds
}

// NewClient makes a client. It sends nothing; Ping or Info finds a cluster
// that is not there.
func NewClient(config Config) (*Client, error) {
	if len(config.Addresses) == 0 {
		return nil, ErrNoNodes
	}
	c := &Client{config: config, maxBody: config.MaxResponseSize, dead: config.DeadTimeout}
	if c.maxBody <= 0 {
		c.maxBody = DefaultMaxResponseSize
	}
	if c.dead <= 0 {
		c.dead = DefaultDeadTimeout
	}
	for _, a := range config.Addresses {
		u, err := url.Parse(strings.TrimSuffix(a, "/"))
		if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
			return nil, fmt.Errorf("elastic: invalid address %q", redact(a))
		}
		if u.User != nil {
			return nil, fmt.Errorf("elastic: address %q carries credentials; set Username and Password", redact(a))
		}
		c.nodes = append(c.nodes, &node{url: u, base: u.String()})
	}
	switch {
	case config.APIKey != "":
		c.auth = "ApiKey " + config.APIKey
	case config.BearerToken != "":
		c.auth = "Bearer " + config.BearerToken
	case config.Username != "":
		c.auth = "Basic " + base64.StdEncoding.EncodeToString([]byte(config.Username+":"+config.Password))
	}
	transport := config.Transport
	if transport == nil {
		t := http.DefaultTransport.(*http.Transport).Clone()
		t.TLSClientConfig = config.TLS
		t.MaxIdleConnsPerHost = 32
		transport = t
	}
	c.http = &http.Client{Transport: transport}
	return c, nil
}

// Connect parses connString with ParseConfig, makes a client and asks the
// cluster who it is.
func Connect(ctx context.Context, connString string) (*Client, error) {
	config, err := ParseConfig(connString)
	if err != nil {
		return nil, err
	}
	c, err := NewClient(*config)
	if err != nil {
		return nil, err
	}
	if _, err := c.Info(ctx); err != nil {
		c.Close()
		return nil, err
	}
	return c, nil
}

func redact(address string) string {
	if u, err := url.Parse(address); err == nil && u.User != nil {
		u.User = url.User("redacted")
		return u.String()
	}
	return address
}

// Close closes the client's idle connections.
func (c *Client) Close() { c.http.CloseIdleConnections() }

// Info is what the cluster says of itself.
type Info struct {
	Name        string
	ClusterName string
	ClusterUUID string
	// Distribution is elasticsearch or opensearch.
	Distribution string
	Version      string
}

// OpenSearch reports whether the cluster is OpenSearch.
func (i Info) OpenSearch() bool { return i.Distribution == "opensearch" }

// Info asks the cluster who it is. The answer is kept: a client tells
// Elasticsearch from OpenSearch by it where their APIs differ.
func (c *Client) Info(ctx context.Context) (Info, error) {
	var raw struct {
		Name        string `json:"name"`
		ClusterName string `json:"cluster_name"`
		ClusterUUID string `json:"cluster_uuid"`
		Version     struct {
			Number       string `json:"number"`
			Distribution string `json:"distribution"`
		} `json:"version"`
	}
	if err := c.Do(ctx, http.MethodGet, "/", nil, nil, &raw); err != nil {
		return Info{}, err
	}
	info := Info{Name: raw.Name, ClusterName: raw.ClusterName, ClusterUUID: raw.ClusterUUID, Version: raw.Version.Number, Distribution: raw.Version.Distribution}
	if info.Distribution == "" {
		info.Distribution = "elasticsearch"
	}
	c.infoOnce.Do(func() { c.info = info })
	return info, nil
}

func (c *Client) distribution(ctx context.Context) (Info, error) {
	c.infoOnce.Do(func() {
		var raw Info
		raw, c.infoErr = c.Info(ctx)
		c.info = raw
	})
	if c.infoErr != nil {
		// Ask again next time rather than keep a failure.
		err := c.infoErr
		c.infoOnce = sync.Once{}
		c.infoErr = nil
		return Info{}, err
	}
	return c.info, nil
}

// Ping makes a round trip: HEAD /.
func (c *Client) Ping(ctx context.Context) error {
	return c.Do(ctx, http.MethodHead, "/", nil, nil, nil)
}

// pick returns the nodes to try, starting at the next in turn, live ones
// before dead ones.
func (c *Client) pick() []*node {
	n := len(c.nodes)
	start := int((c.next.Add(1) - 1) % uint32(n))
	now := time.Now().UnixNano()
	order := make([]*node, 0, n)
	var dead []*node
	for i := range n {
		nd := c.nodes[(start+i)%n]
		if nd.deadUntil.Load() > now {
			dead = append(dead, nd)
			continue
		}
		order = append(order, nd)
	}
	return append(order, dead...)
}

// body is a request body: nil, []byte, json.RawMessage, string,
// io.Reader (read in full, so it can be sent again), or anything else,
// which is encoded as JSON.
func encodeBody(body any) ([]byte, error) {
	switch b := body.(type) {
	case nil:
		return nil, nil
	case []byte:
		return b, nil
	case json.RawMessage:
		return b, nil
	case string:
		return []byte(b), nil
	case io.Reader:
		return io.ReadAll(b)
	}
	return json.Marshal(body)
}

// Do sends a request to the cluster and decodes a 2xx response's JSON into
// dest, if dest is not nil; dest may be a *[]byte or *json.RawMessage for
// the body as it is. Any other status is an *Error. path is the API path,
// such as /my-index/_doc/1, escaped as it should be sent.
//
// A request that cannot reach a node goes to the next. A GET, HEAD, PUT or
// DELETE, which run the same however many times they arrive, goes to the
// next also on a 502, 503 or 504; a POST does only if it never reached a
// node, so that it is never run twice.
func (c *Client) Do(ctx context.Context, method, path string, query url.Values, body, dest any) error {
	payload, err := encodeBody(body)
	if err != nil {
		return fmt.Errorf("elastic: encoding the request: %w", err)
	}
	contentType := "application/json"
	if strings.HasSuffix(path, "/_bulk") || strings.Contains(path, "/_bulk?") || strings.HasSuffix(path, "/_msearch") {
		contentType = "application/x-ndjson"
	}
	return c.do(ctx, method, path, query, payload, contentType, dest)
}

func (c *Client) do(ctx context.Context, method, path string, query url.Values, payload []byte, contentType string, dest any) error {
	if !strings.HasPrefix(path, "/") {
		path = "/" + path
	}
	gzipped := false
	if c.config.CompressRequestBody && len(payload) > 1024 {
		var buf bytes.Buffer
		zw := gzip.NewWriter(&buf)
		_, _ = zw.Write(payload)
		_ = zw.Close()
		payload, gzipped = buf.Bytes(), true
	}
	idempotent := method == http.MethodGet || method == http.MethodHead || method == http.MethodPut || method == http.MethodDelete
	var lastErr error
	for _, nd := range c.pick() {
		if err := ctx.Err(); err != nil {
			return err
		}
		target := nd.base + path
		if len(query) > 0 {
			sep := "?"
			if strings.Contains(path, "?") {
				sep = "&"
			}
			target += sep + query.Encode()
		}
		var reader io.Reader
		if payload != nil {
			reader = bytes.NewReader(payload)
		}
		req, err := http.NewRequestWithContext(ctx, method, target, reader)
		if err != nil {
			return fmt.Errorf("elastic: %w", err)
		}
		for k, vs := range c.config.Header {
			req.Header[k] = vs
		}
		if payload != nil {
			req.Header.Set("Content-Type", contentType)
			if gzipped {
				req.Header.Set("Content-Encoding", "gzip")
			}
		}
		req.Header.Set("Accept", "application/json")
		if c.auth != "" {
			req.Header.Set("Authorization", c.auth)
		}
		resp, err := c.http.Do(req)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return ctxErr
			}
			nd.deadUntil.Store(time.Now().Add(c.dead).UnixNano())
			lastErr = &ConnError{Address: nd.url.Host, Err: unwrapURLError(err)}
			if idempotent || neverSent(err) {
				continue
			}
			return lastErr
		}
		err = c.response(resp, method, dest)
		var apiErr *Error
		if errors.As(err, &apiErr) && idempotent && (apiErr.Status == 502 || apiErr.Status == 503 || apiErr.Status == 504) {
			nd.deadUntil.Store(time.Now().Add(c.dead).UnixNano())
			lastErr = err
			continue
		}
		nd.deadUntil.Store(0)
		return err
	}
	return lastErr
}

// neverSent reports whether a transport error happened before any of the
// request could have reached the server: the dial failed.
func neverSent(err error) bool {
	var op *net.OpError
	return errors.As(err, &op) && op.Op == "dial"
}

func unwrapURLError(err error) error {
	var u *url.Error
	if errors.As(err, &u) {
		return u.Err
	}
	return err
}

func (c *Client) response(resp *http.Response, method string, dest any) error {
	defer resp.Body.Close()
	body, err := io.ReadAll(io.LimitReader(resp.Body, c.maxBody+1))
	if err != nil {
		return &ConnError{Address: resp.Request.URL.Host, Err: err}
	}
	if int64(len(body)) > c.maxBody {
		return fmt.Errorf("%w: more than %d bytes", ErrResponseTooLarge, c.maxBody)
	}
	if resp.StatusCode >= 300 {
		return parseError(resp.StatusCode, body)
	}
	if dest == nil || method == http.MethodHead {
		return nil
	}
	switch d := dest.(type) {
	case *[]byte:
		*d = body
		return nil
	case *json.RawMessage:
		*d = body
		return nil
	}
	if err := json.Unmarshal(body, dest); err != nil {
		return fmt.Errorf("elastic: decoding the response: %w", err)
	}
	return nil
}
