// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"fmt"
	"math/rand/v2"
	"net"
	"net/url"
	"os"
	"strconv"
	"strings"
	"time"
)

// ParseConfig reads a connection string: mongodb://user:pass@host1,host2/db?options
// or mongodb+srv://user:pass@cluster.example.com/db?options. A mongodb+srv
// string is resolved later, when the Client connects, from the SRV and TXT
// records of its host. An option caduceus does not know is refused, so that
// a misspelt one is not silently ignored.
func ParseConfig(uri string) (*Config, error) {
	c, err := parseConfig(uri)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidURI, err)
	}
	return c, nil
}

func parseConfig(uri string) (*Config, error) {
	c := &Config{RetryWrites: true, RetryReads: true, ZlibLevel: -1}
	var rest string
	srv := false
	switch {
	case strings.HasPrefix(uri, "mongodb://"):
		rest = uri[len("mongodb://"):]
	case strings.HasPrefix(uri, "mongodb+srv://"):
		rest, srv = uri[len("mongodb+srv://"):], true
	default:
		return nil, fmt.Errorf("scheme must be mongodb:// or mongodb+srv://")
	}
	var query string
	if i := strings.IndexByte(rest, '?'); i >= 0 {
		rest, query = rest[:i], rest[i+1:]
	}
	hostPart, path := rest, ""
	if i := strings.IndexByte(rest, '/'); i >= 0 {
		hostPart, path = rest[:i], rest[i+1:]
	}
	var user, pass string
	hasUser := false
	if i := strings.LastIndexByte(hostPart, '@'); i >= 0 {
		userinfo := hostPart[:i]
		hostPart = hostPart[i+1:]
		hasUser = true
		u, p, hasPass := strings.Cut(userinfo, ":")
		var err error
		if user, err = url.PathUnescape(u); err != nil || strings.ContainsAny(u, "@/") {
			return nil, fmt.Errorf("the user name is not percent-encoded")
		}
		if hasPass {
			if pass, err = url.PathUnescape(p); err != nil || strings.ContainsAny(p, ":@/") {
				return nil, fmt.Errorf("the password is not percent-encoded")
			}
		}
	}
	if hostPart == "" {
		return nil, fmt.Errorf("no host")
	}
	for h := range strings.SplitSeq(hostPart, ",") {
		h, err := url.PathUnescape(h)
		if err != nil || h == "" {
			return nil, fmt.Errorf("an empty or malformed host")
		}
		if strings.HasSuffix(h, ".sock") {
			c.Hosts = append(c.Hosts, h)
			continue
		}
		if _, _, err := net.SplitHostPort(h); err != nil {
			h = net.JoinHostPort(strings.Trim(h, "[]"), "27017")
		} else if srv {
			return nil, fmt.Errorf("mongodb+srv takes a host without a port")
		}
		c.Hosts = append(c.Hosts, h)
	}
	if srv {
		if len(c.Hosts) != 1 {
			return nil, fmt.Errorf("mongodb+srv takes one host")
		}
		host, _, _ := net.SplitHostPort(c.Hosts[0])
		if strings.Count(host, ".") < 1 {
			return nil, fmt.Errorf("a mongodb+srv host needs a domain")
		}
		c.srvHost = host
		c.Hosts = nil
		c.TLS = &tls.Config{ServerName: host}
	}
	db, err := url.PathUnescape(path)
	if err != nil {
		return nil, fmt.Errorf("malformed database name")
	}
	if hasUser {
		c.Auth = &Credential{Username: user, Password: pass, Source: db}
	}
	values, err := url.ParseQuery(query)
	if err != nil {
		return nil, fmt.Errorf("malformed options")
	}
	if err := c.applyOptions(values, srv); err != nil {
		return nil, err
	}
	if c.Auth != nil && c.Auth.Source == "" {
		switch c.Auth.Mechanism {
		case "PLAIN", "MONGODB-X509", "GSSAPI", "MONGODB-AWS", "MONGODB-OIDC":
			c.Auth.Source = "$external"
		default:
			c.Auth.Source = "admin"
		}
	}
	if c.Direct && len(c.Hosts) > 1 {
		return nil, fmt.Errorf("directConnection takes one host")
	}
	if c.Direct && srv {
		return nil, fmt.Errorf("directConnection cannot be used with mongodb+srv")
	}
	return c, nil
}

type tlsOptions struct {
	set, on                       bool
	caFile, certKeyFile, certPass string
	insecure, noVerify, noHost    bool
}

func (c *Config) applyOptions(values url.Values, srv bool) error {
	var t tlsOptions
	if srv {
		t.set, t.on = true, true
	}
	for rawKey, vals := range values {
		v := vals[len(vals)-1]
		key := strings.ToLower(rawKey)
		ms := func() (time.Duration, error) {
			n, err := strconv.ParseInt(v, 10, 64)
			if err != nil || n < 0 {
				return 0, fmt.Errorf("%s must be a number of milliseconds", rawKey)
			}
			return time.Duration(n) * time.Millisecond, nil
		}
		boolean := func() (bool, error) {
			switch strings.ToLower(v) {
			case "true":
				return true, nil
			case "false":
				return false, nil
			}
			return false, fmt.Errorf("%s must be true or false", rawKey)
		}
		var err error
		switch key {
		case "replicaset":
			c.ReplicaSet = v
		case "directconnection":
			c.Direct, err = boolean()
		case "loadbalanced":
			if v == "true" {
				return fmt.Errorf("loadBalanced is not supported yet")
			}
		case "authsource":
			if c.Auth == nil {
				c.Auth = &Credential{}
			}
			c.Auth.Source = v
		case "authmechanism":
			if c.Auth == nil {
				c.Auth = &Credential{}
			}
			switch v {
			case "SCRAM-SHA-1", "SCRAM-SHA-256", "PLAIN", "MONGODB-X509":
				c.Auth.Mechanism = v
			default:
				return fmt.Errorf("authMechanism %q is not supported", v)
			}
		case "authmechanismproperties":
			if c.Auth == nil {
				c.Auth = &Credential{}
			}
			c.Auth.Properties = map[string]string{}
			for kv := range strings.SplitSeq(v, ",") {
				k, val, ok := strings.Cut(kv, ":")
				if !ok {
					return fmt.Errorf("authMechanismProperties must be key:value pairs")
				}
				c.Auth.Properties[k] = val
			}
		case "tls", "ssl":
			var on bool
			if on, err = boolean(); err == nil {
				if t.set && t.on != on && !srv {
					return fmt.Errorf("tls and ssl disagree")
				}
				t.set, t.on = true, on
			}
		case "tlscafile":
			t.caFile = v
		case "tlscertificatekeyfile":
			t.certKeyFile = v
		case "tlscertificatekeyfilepassword":
			t.certPass = v
		case "tlsinsecure":
			t.insecure, err = boolean()
		case "tlsallowinvalidcertificates":
			t.noVerify, err = boolean()
		case "tlsallowinvalidhostnames":
			t.noHost, err = boolean()
		case "appname":
			c.AppName = v
		case "compressors":
			for comp := range strings.SplitSeq(v, ",") {
				if comp == "zlib" {
					c.Compressors = append(c.Compressors, comp)
				}
				// snappy and zstd are not in the standard library: skipped, so
				// the server picks zlib or nothing.
			}
		case "zlibcompressionlevel":
			n, convErr := strconv.Atoi(v)
			if convErr != nil || n < -1 || n > 9 {
				return fmt.Errorf("zlibCompressionLevel must be -1 to 9")
			}
			c.ZlibLevel = n
		case "connecttimeoutms":
			c.ConnectTimeout, err = ms()
		case "sockettimeoutms":
			c.SocketTimeout, err = ms()
		case "serverselectiontimeoutms":
			c.ServerSelectionTimeout, err = ms()
		case "heartbeatfrequencyms":
			c.HeartbeatInterval, err = ms()
		case "localthresholdms":
			c.LocalThreshold, err = ms()
		case "maxidletimems":
			c.MaxConnIdleTime, err = ms()
		case "maxpoolsize", "minpoolsize", "maxconnecting":
			n, convErr := strconv.ParseInt(v, 10, 32)
			if convErr != nil || n < 0 {
				return fmt.Errorf("%s must be a non-negative number", rawKey)
			}
			switch key {
			case "maxpoolsize":
				c.MaxPoolSize = int32(n)
			case "minpoolsize":
				c.MinPoolSize = int32(n)
			}
		case "readpreference":
			c.ReadPreference.Mode, err = parseReadMode(v)
		case "readpreferencetags":
			for _, tv := range vals {
				set := map[string]string{}
				if tv != "" {
					for kv := range strings.SplitSeq(tv, ",") {
						k, val, ok := strings.Cut(kv, ":")
						if !ok {
							return fmt.Errorf("readPreferenceTags must be key:value pairs")
						}
						set[k] = val
					}
				}
				c.ReadPreference.TagSets = append(c.ReadPreference.TagSets, set)
			}
		case "maxstalenessseconds":
			n, convErr := strconv.Atoi(v)
			if convErr != nil {
				return fmt.Errorf("maxStalenessSeconds must be a number")
			}
			if n > 0 && n < 90 {
				return fmt.Errorf("maxStalenessSeconds must be at least 90")
			}
			if n > 0 {
				c.ReadPreference.MaxStaleness = time.Duration(n) * time.Second
			}
		case "readconcernlevel":
			c.ReadConcern.Level = v
		case "w":
			if c.WriteConcern == nil {
				c.WriteConcern = &WriteConcern{}
			}
			if n, convErr := strconv.Atoi(v); convErr == nil {
				c.WriteConcern.W = n
			} else {
				c.WriteConcern.W = v
			}
		case "wtimeoutms":
			if c.WriteConcern == nil {
				c.WriteConcern = &WriteConcern{}
			}
			c.WriteConcern.WTimeout, err = ms()
		case "journal":
			if c.WriteConcern == nil {
				c.WriteConcern = &WriteConcern{}
			}
			var j bool
			j, err = boolean()
			c.WriteConcern.Journal = &j
		case "retrywrites":
			c.RetryWrites, err = boolean()
		case "retryreads":
			c.RetryReads, err = boolean()
		case "srvservicename":
			c.SRVServiceName = v
		case "srvmaxhosts":
			c.SRVMaxHosts, err = strconv.Atoi(v)
		default:
			return fmt.Errorf("unknown option %q", rawKey)
		}
		if err != nil {
			return err
		}
	}
	if t.on || (!t.set && (t.caFile != "" || t.certKeyFile != "")) {
		cfg, err := t.config(c.TLS)
		if err != nil {
			return err
		}
		c.TLS = cfg
	} else if t.set && !t.on {
		c.TLS = nil
	}
	return nil
}

func (t tlsOptions) config(base *tls.Config) (*tls.Config, error) {
	cfg := &tls.Config{MinVersion: tls.VersionTLS12}
	if base != nil {
		cfg = base.Clone()
	}
	if t.caFile != "" {
		pem, err := os.ReadFile(t.caFile)
		if err != nil {
			return nil, fmt.Errorf("tlsCAFile: %w", err)
		}
		pool := x509.NewCertPool()
		if !pool.AppendCertsFromPEM(pem) {
			return nil, fmt.Errorf("tlsCAFile holds no certificate")
		}
		cfg.RootCAs = pool
	}
	if t.certKeyFile != "" {
		data, err := os.ReadFile(t.certKeyFile)
		if err != nil {
			return nil, fmt.Errorf("tlsCertificateKeyFile: %w", err)
		}
		cert, err := keyPair(data, t.certPass)
		if err != nil {
			return nil, fmt.Errorf("tlsCertificateKeyFile: %w", err)
		}
		cfg.Certificates = []tls.Certificate{cert}
	}
	if t.insecure || t.noVerify {
		cfg.InsecureSkipVerify = true
	} else if t.noHost {
		// Verify the chain but not the name.
		roots := cfg.RootCAs
		cfg.InsecureSkipVerify = true
		cfg.VerifyConnection = func(cs tls.ConnectionState) error {
			opts := x509.VerifyOptions{Roots: roots, Intermediates: x509.NewCertPool()}
			for _, c := range cs.PeerCertificates[1:] {
				opts.Intermediates.AddCert(c)
			}
			_, err := cs.PeerCertificates[0].Verify(opts)
			return err
		}
	}
	return cfg, nil
}

// keyPair reads a certificate and its key from one PEM file, as MongoDB's
// tlsCertificateKeyFile holds them.
func keyPair(data []byte, password string) (tls.Certificate, error) {
	if password != "" {
		var out []byte
		for rest := data; ; {
			var block *pem.Block
			block, rest = pem.Decode(rest)
			if block == nil {
				break
			}
			//nolint:staticcheck // the legacy encryption is what such files use.
			if x509.IsEncryptedPEMBlock(block) {
				der, err := x509.DecryptPEMBlock(block, []byte(password))
				if err != nil {
					return tls.Certificate{}, fmt.Errorf("decrypt the key: %w", err)
				}
				block = &pem.Block{Type: block.Type, Bytes: der}
			}
			out = append(out, pem.EncodeToMemory(block)...)
		}
		data = out
	}
	return tls.X509KeyPair(data, data)
}

// resolveSRV fills Hosts, and options from TXT, for a mongodb+srv string.
func (c *Config) resolveSRV(ctx context.Context, r *net.Resolver) error {
	if c.srvHost == "" {
		return nil
	}
	service := c.SRVServiceName
	if service == "" {
		service = "mongodb"
	}
	_, addrs, err := r.LookupSRV(ctx, service, "tcp", c.srvHost)
	if err != nil {
		return fmt.Errorf("mongo: SRV lookup for %s: %w", c.srvHost, err)
	}
	parent := c.srvHost[strings.IndexByte(c.srvHost, '.'):]
	var hosts []string
	for _, a := range addrs {
		target := strings.TrimSuffix(a.Target, ".")
		if !strings.HasSuffix(target, parent) {
			return fmt.Errorf("mongo: SRV record %s is not under %s", target, parent)
		}
		hosts = append(hosts, net.JoinHostPort(target, strconv.Itoa(int(a.Port))))
	}
	if len(hosts) == 0 {
		return fmt.Errorf("mongo: no SRV records for %s", c.srvHost)
	}
	if c.SRVMaxHosts > 0 && len(hosts) > c.SRVMaxHosts {
		rand.Shuffle(len(hosts), func(i, j int) { hosts[i], hosts[j] = hosts[j], hosts[i] })
		hosts = hosts[:c.SRVMaxHosts]
	}
	c.Hosts = hosts
	txts, err := r.LookupTXT(ctx, c.srvHost)
	if err == nil && len(txts) > 1 {
		return fmt.Errorf("mongo: %s has more than one TXT record", c.srvHost)
	}
	if len(txts) == 1 {
		values, err := url.ParseQuery(txts[0])
		if err != nil {
			return fmt.Errorf("mongo: malformed TXT record")
		}
		for k, v := range values {
			switch strings.ToLower(k) {
			case "authsource":
				if c.Auth != nil && (c.Auth.Source == "" || c.Auth.Source == "admin") {
					c.Auth.Source = v[0]
				}
			case "replicaset":
				if c.ReplicaSet == "" {
					c.ReplicaSet = v[0]
				}
			case "loadbalanced":
				if v[0] == "true" {
					return fmt.Errorf("mongo: loadBalanced is not supported yet")
				}
			default:
				return fmt.Errorf("mongo: TXT record option %q is not allowed", k)
			}
		}
	}
	return nil
}
