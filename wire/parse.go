// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/pem"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"os/user"
	"strconv"
	"strings"
	"time"
)

// ParseConfig resolves a connection string, in URL form
// (postgres://user:password@host:port/database?sslmode=require) or keyword/value
// form (host=db user=app sslmode=require), the way libpq does for a single host.
//
// What the string leaves out is taken from the PG* environment variables libpq
// reads — PGHOST, PGPORT, PGUSER, PGPASSWORD, PGDATABASE, PGSSLMODE,
// PGSSLROOTCERT, PGSSLCERT, PGSSLKEY, PGAPPNAME, PGCONNECT_TIMEOUT, PGPASSFILE —
// and a password from the password file. Everything is read here, once; a
// Config never goes back to the environment.
//
// Not supported, and refused rather than ignored: several hosts in one string,
// and service files. Settings that only pgx understood (statement_cache_capacity,
// default_query_exec_mode, pool_*) are not sent to the server, so a string
// written for pgx still connects; caduceus.ParseOptions and
// caduceus.ParsePoolConfig read them.
func ParseConfig(connString string) (*Config, error) {
	settings, err := parseSettings(connString)
	if err != nil {
		return nil, err
	}
	if err := addService(settings); err != nil {
		return nil, err
	}
	addEnvironment(settings)
	return buildConfig(settings)
}

// connectionKeys describe the connection rather than the session, so they are
// not sent to the server.
var connectionKeys = map[string]bool{
	"host": true, "port": true, "user": true, "password": true, "dbname": true,
	"sslmode": true, "sslrootcert": true, "sslcert": true, "sslkey": true,
	"sslsni": true, "sslpassword": true, "connect_timeout": true, "passfile": true,
	"target_session_attrs": true, "hostaddr": true,
	"min_protocol_version": true, "max_protocol_version": true,
	"require_auth": true, "channel_binding": true, "sslnegotiation": true,
	"service": true, "servicefile": true,
	"oauth_issuer": true, "oauth_client_id": true, "oauth_client_secret": true, "oauth_scope": true,
	"krbsrvname": true, "krbspn": true, "gsslib": true, "gssencmode": true, "gssdelegation": true,
	"keepalives": true, "keepalives_idle": true, "keepalives_interval": true, "keepalives_count": true,
	"tcp_user_timeout": true, "load_balance_hosts": true, "requirepeer": true,
	"fallback_application_name": true, "requiressl": true,
	"sslcrl": true, "sslcrldir": true, "sslcompression": true, "sslcertmode": true, "sslkeylogfile": true,
	"ssl_min_protocol_version": true, "ssl_max_protocol_version": true,
}

// unsupportedKeys are libpq's for what caduceus does not do. Each is refused
// by name rather than sent on, where the server would refuse it as a setting
// it does not know.
var unsupportedKeys = map[string]string{
	"scram_client_key": "a SCRAM login from stored keys",
	"scram_server_key": "a SCRAM login from stored keys",
}

// clientOnlyKeys are settings pgx read from a connection string. Passing them on
// would make the server refuse the connection as an unrecognised parameter.
var clientOnlyKeys = map[string]bool{
	"statement_cache_capacity": true, "description_cache_capacity": true,
	"default_query_exec_mode": true, "min_read_buffer_size": true,
	"pool_max_conns": true, "pool_min_conns": true, "pool_max_conn_lifetime": true,
	"pool_max_conn_idle_time": true, "pool_health_check_period": true,
	"pool_max_conn_lifetime_jitter": true, "pool_min_idle_conns": true,
}

var environment = [][2]string{
	{"PGHOST", "host"}, {"PGPORT", "port"}, {"PGDATABASE", "dbname"},
	{"PGUSER", "user"}, {"PGPASSWORD", "password"}, {"PGSSLMODE", "sslmode"},
	{"PGSSLROOTCERT", "sslrootcert"}, {"PGSSLCERT", "sslcert"},
	{"PGSSLKEY", "sslkey"}, {"PGAPPNAME", "application_name"},
	{"PGCONNECT_TIMEOUT", "connect_timeout"}, {"PGPASSFILE", "passfile"},
	{"PGTARGETSESSIONATTRS", "target_session_attrs"},
	{"PGMINPROTOCOLVERSION", "min_protocol_version"},
	{"PGMAXPROTOCOLVERSION", "max_protocol_version"},
	{"PGREQUIREAUTH", "require_auth"}, {"PGCHANNELBINDING", "channel_binding"},
	{"PGSSLNEGOTIATION", "sslnegotiation"}, {"PGSSLSNI", "sslsni"},
	{"PGTCPUSERTIMEOUT", "tcp_user_timeout"}, {"PGSSLKEYLOGFILE", "sslkeylogfile"},
	{"PGKRBSRVNAME", "krbsrvname"}, {"PGGSSLIB", "gsslib"}, {"PGGSSENCMODE", "gssencmode"},
	{"PGHOSTADDR", "hostaddr"}, {"PGSSLCRL", "sslcrl"}, {"PGSSLCRLDIR", "sslcrldir"},
	{"PGSSLCERTMODE", "sslcertmode"}, {"PGSSLCOMPRESSION", "sslcompression"},
	{"PGSSLMINPROTOCOLVERSION", "ssl_min_protocol_version"},
	{"PGSSLMAXPROTOCOLVERSION", "ssl_max_protocol_version"},
	{"PGREQUIREPEER", "requirepeer"}, {"PGLOADBALANCEHOSTS", "load_balance_hosts"},
	{"PGOPTIONS", "options"}, {"PGCLIENTENCODING", "client_encoding"},
	{"PGDATESTYLE", "datestyle"}, {"PGTZ", "timezone"}, {"PGGEQO", "geqo"},
}

func parseSettings(text string) (map[string]string, error) {
	if strings.HasPrefix(text, "postgres://") || strings.HasPrefix(text, "postgresql://") {
		return parseURL(text)
	}
	return parseKeywords(text)
}

func parseURL(text string) (map[string]string, error) {
	text, hostPart := cutHosts(text)
	parsed, err := url.Parse(text)
	if err != nil {
		return nil, ErrInvalidConnString
	}
	parsed.Host = hostPart
	settings := map[string]string{}
	if parsed.User != nil {
		settings["user"] = parsed.User.Username()
		if password, ok := parsed.User.Password(); ok {
			settings["password"] = password
		}
	}
	if hosts, ports := splitHosts(parsed.Host); hosts != "" {
		settings["host"] = hosts
		if strings.Trim(ports, ",") != "" {
			settings["port"] = ports
		}
	}
	if database := strings.TrimPrefix(parsed.Path, "/"); database != "" {
		settings["dbname"] = database
	}
	for key, values := range parsed.Query() {
		settings[key] = values[len(values)-1]
	}
	return settings, nil
}

// parseKeywords reads libpq's keyword/value form: key=value pairs separated by
// whitespace, a value optionally single-quoted, with backslash escaping a quote
// or a backslash.
func parseKeywords(text string) (map[string]string, error) {
	settings := map[string]string{}
	for text = strings.TrimSpace(text); text != ""; text = strings.TrimSpace(text) {
		equals := strings.IndexByte(text, '=')
		if equals <= 0 {
			return nil, ErrInvalidConnString
		}
		key := strings.TrimSpace(text[:equals])
		value, rest, err := keywordValue(strings.TrimLeft(text[equals+1:], " \t\n\r"))
		if err != nil {
			return nil, err
		}
		settings[key] = value
		text = rest
	}
	return settings, nil
}

func keywordValue(text string) (string, string, error) {
	var value strings.Builder
	quoted := strings.HasPrefix(text, "'")
	if quoted {
		text = text[1:]
	}
	for i := 0; i < len(text); i++ {
		switch c := text[i]; {
		case c == '\\' && i+1 < len(text):
			i++
			value.WriteByte(text[i])
		case quoted && c == '\'':
			return value.String(), text[i+1:], nil
		case !quoted && (c == ' ' || c == '\t' || c == '\n' || c == '\r'):
			return value.String(), text[i:], nil
		default:
			value.WriteByte(c)
		}
	}
	if quoted {
		return "", "", fmt.Errorf("%w: unterminated quoted value", ErrInvalidConnString)
	}
	return value.String(), "", nil
}

func addEnvironment(settings map[string]string) {
	for _, pair := range environment {
		if _, set := settings[pair[1]]; set {
			continue
		}
		if value, ok := os.LookupEnv(pair[0]); ok {
			settings[pair[1]] = value
		}
	}
}

func buildConfig(settings map[string]string) (*Config, error) {
	for key, what := range unsupportedKeys {
		if _, set := settings[key]; set {
			return nil, fmt.Errorf("%w: %s: %s is not supported", ErrInvalidConnString, key, what)
		}
	}
	if settings["requiressl"] == "1" && settings["sslmode"] == "" {
		settings["sslmode"] = "require"
	}
	config := &Config{RuntimeParams: map[string]string{}}
	if err := config.address(settings); err != nil {
		return nil, err
	}
	if err := config.identity(settings); err != nil {
		return nil, err
	}
	if err := config.timeout(settings["connect_timeout"]); err != nil {
		return nil, err
	}
	if err := config.protocol(settings); err != nil {
		return nil, err
	}
	if err := config.sessionAttrs(settings["target_session_attrs"]); err != nil {
		return nil, err
	}
	config.RequireAuth, config.ChannelBinding = settings["require_auth"], settings["channel_binding"]
	config.KerberosServiceName, config.KerberosSPN = settings["krbsrvname"], settings["krbspn"]
	config.OAuthIssuer, config.OAuthClientID = settings["oauth_issuer"], settings["oauth_client_id"]
	config.OAuthClientSecret, config.OAuthScope = settings["oauth_client_secret"], settings["oauth_scope"]
	if err := config.gssEncMode(settings["gssencmode"]); err != nil {
		return nil, err
	}
	if err := config.validAuth(); err != nil {
		return nil, err
	}
	if err := config.transport(settings); err != nil {
		return nil, err
	}
	for key, value := range settings {
		if !connectionKeys[key] && !clientOnlyKeys[key] {
			config.RuntimeParams[key] = value
		}
	}
	if name := settings["fallback_application_name"]; name != "" && settings["application_name"] == "" {
		config.RuntimeParams["application_name"] = name
	}
	if err := config.encryption(settings); err != nil {
		return nil, err
	}
	if err := config.negotiation(settings); err != nil {
		return nil, err
	}
	return config, nil
}

func (c *Config) address(settings map[string]string) error {
	hosts := strings.Split(settings["host"], ",")
	ports := strings.Split(settings["port"], ",")
	addrs, err := hostAddrs(settings["hostaddr"], &hosts)
	if err != nil {
		return err
	}
	if len(ports) != 1 && len(ports) != len(hosts) {
		return fmt.Errorf("%w: %d ports for %d hosts", ErrInvalidConnString, len(ports), len(hosts))
	}
	for i, host := range hosts {
		port, err := parsePort(ports[min(i, len(ports)-1)])
		if err != nil {
			return err
		}
		host = hostFor(host, addrs[i], port)
		if i == 0 {
			c.Host, c.Port, c.HostAddr = host, port, addrs[i]
			continue
		}
		c.Fallbacks = append(c.Fallbacks, &FallbackConfig{Host: host, Port: port, HostAddr: addrs[i]})
	}
	return nil
}

// hostAddrs splits hostaddr, which must name as many addresses as host names
// hosts, or stand in for host when host is not given; an empty entry dials
// its host as usual. It returns an empty address for each host when hostaddr
// is not given.
func hostAddrs(text string, hosts *[]string) ([]string, error) {
	if text == "" {
		return make([]string, len(*hosts)), nil
	}
	addrs := strings.Split(text, ",")
	if len(*hosts) == 1 && (*hosts)[0] == "" {
		*hosts = make([]string, len(addrs))
	}
	if len(addrs) != len(*hosts) {
		return nil, fmt.Errorf("%w: %d addresses in hostaddr for %d hosts", ErrInvalidConnString, len(addrs), len(*hosts))
	}
	for _, addr := range addrs {
		if addr != "" && net.ParseIP(addr) == nil {
			return nil, fmt.Errorf("%w: hostaddr %q is not a numeric IP address", ErrInvalidConnString, addr)
		}
	}
	return addrs, nil
}

// hostFor is the host a server is known by: the one given, or, with none,
// its hostaddr, which TLS then checks the certificate against, or else the
// default.
func hostFor(host, addr string, port uint16) string {
	switch {
	case host != "":
		return host
	case addr != "":
		return addr
	}
	return defaultHost(port)
}

// parsePort reads a port number, 5432 if none is given.
func parsePort(text string) (uint16, error) {
	if text == "" {
		return 5432, nil
	}
	number, err := strconv.ParseUint(text, 10, 16)
	if err != nil || number == 0 {
		return 0, fmt.Errorf("%w: port is not a port number", ErrInvalidConnString)
	}
	return uint16(number), nil
}

// cutHosts takes the host part out of a URL, which url.Parse refuses when it
// lists several hosts, IPv6 among them, and returns the URL without it.
func cutHosts(text string) (string, string) {
	scheme, rest, found := strings.Cut(text, "://")
	if !found {
		return text, ""
	}
	end := strings.IndexAny(rest, "/?")
	if end < 0 {
		end = len(rest)
	}
	authority := rest[:end]
	at := strings.LastIndex(authority, "@")
	return scheme + "://" + authority[:at+1] + rest[end:], authority[at+1:]
}

// splitHosts splits a URL's host part, host:port,host:port, into a list of
// hosts and a list of ports, either of which may have empty entries, as
// key=value strings give them. A host in brackets is an IPv6 address, and one
// percent-encoded, such as %2Fvar%2Frun%2Fpostgresql, a socket directory.
func splitHosts(text string) (string, string) {
	if text == "" {
		return "", ""
	}
	var hosts, ports []string
	for _, part := range strings.Split(text, ",") {
		host, port := splitHostPort(part)
		if unescaped, err := url.PathUnescape(host); err == nil {
			host = unescaped
		}
		hosts, ports = append(hosts, host), append(ports, port)
	}
	return strings.Join(hosts, ","), strings.Join(ports, ",")
}

// splitHostPort splits host:port, or [v6]:port, with the port optional.
func splitHostPort(text string) (string, string) {
	if rest, ok := strings.CutPrefix(text, "["); ok {
		host, port, _ := strings.Cut(rest, "]")
		return host, strings.TrimPrefix(port, ":")
	}
	host, port, _ := strings.Cut(text, ":")
	return host, port
}

// sessionAttrs sets ValidateConnect for target_session_attrs.
func (c *Config) sessionAttrs(attrs string) error {
	validators := map[string]func(context.Context, *Conn) error{
		"read-write":     ValidateReadWrite,
		"read-only":      ValidateReadOnly,
		"primary":        ValidatePrimary,
		"standby":        ValidateStandby,
		"prefer-standby": ValidatePreferStandby,
	}
	if attrs == "" || attrs == "any" {
		return nil
	}
	validate, ok := validators[attrs]
	if !ok {
		return fmt.Errorf("%w: target_session_attrs %q is not one of any, read-write, read-only, primary, standby, prefer-standby", ErrInvalidConnString, attrs)
	}
	c.ValidateConnect = validate
	return nil
}

// defaultHost is a local socket when the server is listening on one, as libpq
// prefers, and localhost otherwise.
func defaultHost(port uint16) string {
	for _, dir := range []string{"/var/run/postgresql", "/private/tmp", "/tmp"} {
		if _, err := os.Stat(dir + "/.s.PGSQL." + strconv.Itoa(int(port))); err == nil {
			return dir
		}
	}
	return "localhost"
}

func (c *Config) identity(settings map[string]string) error {
	c.User = settings["user"]
	if c.User == "" {
		current, err := user.Current()
		if err != nil {
			return fmt.Errorf("%w: no user given and the current one is unknown", ErrInvalidConnString)
		}
		c.User = current.Username
	}
	c.Database = settings["dbname"]
	if c.Database == "" {
		c.Database = c.User
	}
	c.Password = settings["password"]
	if _, given := settings["password"]; !given {
		// Each host has its own line in the file, as in libpq.
		c.Password = passwordFromFile(settings["passfile"], c)
		for _, fallback := range c.Fallbacks {
			fallback.password = passwordFromFile(settings["passfile"], c.at(*fallback))
			fallback.filed = true
		}
	}
	return nil
}

// protocol reads the bounds on the protocol version.
func (c *Config) protocol(settings map[string]string) error {
	var err error
	if c.MinProtocolVersion, err = parseProtocolVersion("min_protocol_version", settings["min_protocol_version"]); err != nil {
		return err
	}
	if c.MaxProtocolVersion, err = parseProtocolVersion("max_protocol_version", settings["max_protocol_version"]); err != nil {
		return err
	}
	if c.minProtocol() > c.firstProtocol() {
		return fmt.Errorf("%w: min_protocol_version is newer than max_protocol_version", ErrInvalidConnString)
	}
	return nil
}

func (c *Config) timeout(text string) error {
	if text == "" {
		return nil
	}
	seconds, err := strconv.Atoi(text)
	if err != nil || seconds < 0 {
		return fmt.Errorf("%w: connect_timeout is not a number of seconds", ErrInvalidConnString)
	}
	c.ConnectTimeout = time.Duration(seconds) * time.Second
	if seconds == 0 {
		// libpq's connect_timeout=0 is no timeout at all.
		c.ConnectTimeout = -1
	}
	return nil
}

// encryption turns sslmode and its companions into a TLS configuration, with
// libpq's meanings: prefer and require encrypt without authenticating the
// server, verify-ca checks its certificate chain, verify-full also checks its
// name. require with a root certificate given verifies the chain, as libpq does.
func (c *Config) encryption(settings map[string]string) error {
	var err error
	if c.TLSConfig, c.TLSFallback, err = hostTLS(c.Host, settings); err != nil {
		return err
	}
	for _, fallback := range c.Fallbacks {
		if fallback.TLSConfig, fallback.TLSFallback, err = hostTLS(fallback.Host, settings); err != nil {
			return err
		}
	}
	return nil
}

// hostTLS is the TLS configuration for one host, checked against its name,
// and whether plaintext is allowed if TLS is not to be had.
func hostTLS(host string, settings map[string]string) (*tls.Config, bool, error) {
	mode, err := sslMode(settings)
	if err != nil {
		return nil, false, err
	}
	if mode == "disable" || mode == "allow" || (&Config{Host: host}).unix() {
		return nil, false, validMode(mode)
	}

	config := &tls.Config{MinVersion: tls.VersionTLS12, ServerName: host}
	if err := tlsVersions(config, settings); err != nil {
		return nil, false, err
	}
	if settings["sslsni"] == "0" {
		config.ServerName = ""
	}
	rootFile := settings["sslrootcert"]

	fallback := false
	switch mode {
	case "prefer":
		config.InsecureSkipVerify = true
		fallback = true
	case "require":
		config.InsecureSkipVerify = rootFile == ""
	case "verify-ca", "verify-full":
	default:
		return nil, false, validMode(mode)
	}

	if err := loadRoots(config, rootFile); err != nil {
		return nil, false, err
	}
	if err := verification(config, mode, host, settings); err != nil {
		return nil, false, err
	}
	if err := clientCertificate(config, settings); err != nil {
		return nil, false, err
	}
	return config, fallback, nil
}

// negotiation reads sslnegotiation: postgres, the default, asks for TLS
// first; direct starts it at once, which libpq allows only where TLS is
// required, since a server that declines it would be retried in plaintext.
func (c *Config) negotiation(settings map[string]string) error {
	switch settings["sslnegotiation"] {
	case "", "postgres":
		return nil
	case "direct":
		if mode := settings["sslmode"]; mode != "require" && mode != "verify-ca" && mode != "verify-full" {
			return fmt.Errorf("%w: sslnegotiation=direct needs sslmode require, verify-ca or verify-full", ErrInvalidConnString)
		}
		c.DirectTLS = true
		return nil
	}
	return fmt.Errorf("%w: sslnegotiation %q is not one of postgres, direct", ErrInvalidConnString, settings["sslnegotiation"])
}

// sslMode is the sslmode in force. sslrootcert=system, as in libpq, makes
// verify-full the default and refuses anything weaker: the system's roots
// vouch for every name a public authority ever signed, so a check of the
// chain alone would take any of them for the server.
func sslMode(settings map[string]string) (string, error) {
	mode := settings["sslmode"]
	if settings["sslrootcert"] != "system" {
		if mode == "" {
			mode = "prefer"
		}
		return mode, nil
	}
	switch mode {
	case "", "verify-full":
		return "verify-full", nil
	}
	return "", fmt.Errorf("%w: sslrootcert=system needs sslmode=verify-full, not %q", ErrInvalidConnString, mode)
}

func validMode(mode string) error {
	switch mode {
	case "disable", "allow", "prefer", "require", "verify-ca", "verify-full":
		return nil
	}
	return fmt.Errorf("%w: sslmode %q is not one of disable, allow, prefer, require, verify-ca, verify-full", ErrInvalidConnString, mode)
}

func loadRoots(config *tls.Config, rootFile string) error {
	if rootFile == "" || rootFile == "system" {
		return nil
	}
	pem, err := os.ReadFile(rootFile)
	if err != nil {
		return fmt.Errorf("%w: reading sslrootcert: %w", ErrInvalidConnString, err)
	}
	config.RootCAs = x509.NewCertPool()
	if !config.RootCAs.AppendCertsFromPEM(pem) {
		return fmt.Errorf("%w: sslrootcert holds no certificate", ErrInvalidConnString)
	}
	return nil
}

func loadClientCertificate(config *tls.Config, certFile, keyFile, password string) error {
	if (certFile == "") != (keyFile == "") {
		return fmt.Errorf("%w: sslcert and sslkey must be given together", ErrInvalidConnString)
	}
	if certFile == "" {
		return nil
	}
	certPEM, err := os.ReadFile(certFile)
	if err != nil {
		return fmt.Errorf("%w: reading sslcert: %w", ErrInvalidConnString, err)
	}
	keyPEM, err := os.ReadFile(keyFile)
	if err != nil {
		return fmt.Errorf("%w: reading sslkey: %w", ErrInvalidConnString, err)
	}
	if keyPEM, err = decryptKey(keyPEM, password); err != nil {
		return err
	}
	pair, err := tls.X509KeyPair(certPEM, keyPEM)
	if err != nil {
		return fmt.Errorf("%w: loading sslcert: %w", ErrInvalidConnString, err)
	}
	config.Certificates = []tls.Certificate{pair}
	return nil
}

// decryptKey decrypts a key encrypted the way OpenSSL's traditional format
// does, with a Proc-Type: 4,ENCRYPTED header, using sslpassword. A key that is
// not encrypted is returned as it is. PKCS #8 encryption, the BEGIN ENCRYPTED
// PRIVATE KEY form, is not something the standard library reads; such a key
// is refused with what to do instead.
func decryptKey(keyPEM []byte, password string) ([]byte, error) {
	block, _ := pem.Decode(keyPEM)
	switch {
	case block == nil:
		return keyPEM, nil
	case block.Type == "ENCRYPTED PRIVATE KEY":
		return nil, fmt.Errorf("%w: sslkey is PKCS #8 encrypted, which is not supported; decrypt it, or convert it with openssl pkey -traditional", ErrInvalidConnString)
	case !x509.IsEncryptedPEMBlock(block): //nolint:staticcheck // the traditional format is what sslpassword decrypts
		return keyPEM, nil
	case password == "":
		return nil, fmt.Errorf("%w: sslkey is encrypted and no sslpassword is given", ErrInvalidConnString)
	}
	der, err := x509.DecryptPEMBlock(block, []byte(password)) //nolint:staticcheck // as above
	if err != nil {
		return nil, fmt.Errorf("%w: sslkey could not be decrypted with sslpassword", ErrInvalidConnString)
	}
	return pem.EncodeToMemory(&pem.Block{Type: block.Type, Bytes: der}), nil
}

// verification sets how the server's certificate is checked: not at all
// where config skips it, which reads no revocation list, as libpq does not;
// its chain alone, short of verify-full; or chain and name, host's. sslcrl
// and sslcrldir are consulted in either of the last two.
func verification(config *tls.Config, mode, host string, settings map[string]string) error {
	if config.InsecureSkipVerify {
		return nil
	}
	revoked, err := loadRevocations(settings["sslcrl"], settings["sslcrldir"])
	if err != nil {
		return err
	}
	switch {
	case mode != "verify-full":
		verifyChain(config, revoked, "")
	case config.ServerName == "":
		// sslsni=0 sends no name, which leaves the standard library none
		// to check either: the name is checked here instead.
		verifyChain(config, revoked, host)
	case revoked != nil:
		config.VerifyConnection = func(state tls.ConnectionState) error { return revoked.check(state.VerifiedChains) }
	}
	return nil
}

// verifyChain makes a configuration check by hand that the server's
// certificate descends from a trusted root, and is for name unless that is
// empty. Without a name it is libpq's verify-ca, which crypto/tls has no mode
// for; with one, verify-full where no name is sent for crypto/tls to check.
func verifyChain(config *tls.Config, revoked *revocations, name string) {
	roots := config.RootCAs
	config.InsecureSkipVerify = true
	config.VerifyPeerCertificate = func(raw [][]byte, _ [][]*x509.Certificate) error {
		if len(raw) == 0 {
			return errors.New("caduceus/wire: server sent no certificate")
		}
		certificates := make([]*x509.Certificate, len(raw))
		for i, der := range raw {
			certificate, err := x509.ParseCertificate(der)
			if err != nil {
				return err
			}
			certificates[i] = certificate
		}
		intermediates := x509.NewCertPool()
		for _, certificate := range certificates[1:] {
			intermediates.AddCert(certificate)
		}
		chains, err := certificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates, DNSName: name})
		if err != nil || revoked == nil {
			return err
		}
		return revoked.check(chains)
	}
}

// Settings returns the settings a connection string spells out, a URL's or
// key=value pairs, as written: nothing is read from the environment, the
// password file or a service file, and nothing is checked. It is for a caller
// that reads settings of its own from the string, as Pool reads pool_max_conns
// and the like, which ParseConfig drops.
func Settings(connString string) (map[string]string, error) {
	return parseSettings(connString)
}
