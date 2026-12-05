// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"context"
	"crypto/md5"
	"crypto/tls"
	"encoding/binary"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"sort"
	"strconv"
	"time"

	"github.com/gsoultan/caduceus/internal/sockio"
)

// Authentication request codes, the first four bytes of an 'R' message.
const (
	authOK           = 0
	authCleartext    = 3
	authMD5          = 5
	authGSS          = 7
	authGSSContinue  = 8
	authSSPI         = 9
	authSASL         = 10
	authSASLContinue = 11
	authSASLFinal    = 12
)

const (
	scramMechanism     = "SCRAM-SHA-256"
	scramPlusMechanism = "SCRAM-SHA-256-PLUS"
)

// maxLoginMessages bounds the exchange before ReadyForQuery, so a server that
// never finishes logging in cannot keep a dial going for ever on a context
// with no deadline.
const maxLoginMessages = 1024

// maxLoginMessageSize bounds each message before ReadyForQuery. What a login
// needs, a GSSAPI token the largest of it, fits many times over; without the
// bound, a header from whoever answered the dial, before it had proved to
// be the server, had the client allocate a gigabyte.
const maxLoginMessageSize = 1 << 20

// alpnProtocol is the ALPN protocol a direct TLS connection asks for.
const alpnProtocol = "postgresql"

// Connect dials the server described by config and logs in: Host and Port,
// or, failing that, each of Fallbacks in turn, until one will have it and
// ValidateConnect, if set, accepts it. AfterConnect then runs on it. A
// failure is a *ConnectError for each server tried, joined.
//
// With sslmode=prefer, a server that declines TLS or fails the handshake is
// dialled again in plaintext, as libpq does.
func Connect(ctx context.Context, config *Config) (*Conn, error) {
	if err := config.validAuth(); err != nil {
		return nil, err
	}
	a := attempt{config: config}
	for _, server := range config.servers() {
		if a.server(ctx, server) {
			break
		}
	}
	return a.result(ctx)
}

// connectOnce connects to the one server one names, within ConnectTimeout.
func connectOnce(ctx context.Context, one *Config) (*Conn, error) {
	if timeout := one.connectTimeout(); timeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	conn, err := dial(ctx, one, one.firstProtocol())
	if retry, ok := retryVersion(one, err); ok {
		return dial(ctx, one, retry)
	}
	return conn, err
}

// retryVersion is the version to ask for once more when a startup packet's
// version was refused outright: 3.0, if min_protocol_version allows it.
// What 3.0 is answered with is the result, so there is one more dial at most.
func retryVersion(config *Config, err error) (ProtocolVersion, bool) {
	var refusal *versionRefusal
	if !errors.As(err, &refusal) || config.minProtocol() > Protocol30 {
		return 0, false
	}
	return Protocol30, true
}

// dial connects asking for a protocol version, in plaintext once more if
// TLS is preferred but not to be had.
func dial(ctx context.Context, config *Config, version ProtocolVersion) (*Conn, error) {
	conn, err := connect(ctx, config, config.TLSConfig, version)
	if err == nil || config.TLSConfig == nil || !config.TLSFallback || !fallbackWorthy(err) {
		return conn, err
	}
	return connect(ctx, config, nil, version)
}

// fallbackWorthy reports whether a failure was TLS's rather than the server's
// verdict on the login, which is the only kind a plaintext retry could cure.
//
// A login refused here, for require_auth or channel_binding, is not one:
// plaintext would be refused the same, or worse, let through unbound.
func fallbackWorthy(err error) bool {
	var serverErr *Error
	refused := errors.Is(err, ErrRequireAuth) || errors.Is(err, ErrChannelBinding) || errors.Is(err, ErrSSLCertMode) || errors.Is(err, ErrRevoked) || errors.Is(err, ErrRequirePeer)
	return !errors.As(err, &serverErr) && ctxErr(err) == nil && !refused
}

func ctxErr(err error) error {
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		return err
	}
	return nil
}

func connect(ctx context.Context, config *Config, tlsConfig *tls.Config, version ProtocolVersion) (*Conn, error) {
	network, address := config.target()
	netConn, err := config.dialer()(ctx, network, address)
	if err != nil {
		return nil, err
	}
	if err := config.peer(network, netConn); err != nil {
		_ = netConn.Close()
		return nil, err
	}
	netConn = sockio.Wrap(netConn)

	// A context ending mid-login has to interrupt a read already blocked, and a
	// deadline in the past is how a connection is told to.
	stop := context.AfterFunc(ctx, func() { _ = netConn.SetDeadline(time.Unix(1, 0)) })
	if deadline, ok := ctx.Deadline(); ok {
		_ = netConn.SetDeadline(deadline)
	}

	c := &Conn{
		netConn:  netConn,
		config:   config,
		rbuf:     make([]byte, initialReadBuffer),
		params:   make(map[string]string, 16),
		protocol: version,
	}
	err = c.login(ctx, tlsConfig)
	interrupted := !stop()
	if err == nil && interrupted {
		// Logged in, but the deadline was already moved into the past.
		err = context.Cause(ctx)
	}
	if err != nil {
		_ = c.netConn.Close()
		if isTimeout(err) {
			awaitExpiry(ctx)
		}
		if ctx.Err() != nil && ctxErr(err) == nil {
			err = errors.Join(context.Cause(ctx), err)
		}
		return nil, err
	}
	_ = c.netConn.SetDeadline(time.Time{})
	return c, nil
}

func (c *Conn) login(ctx context.Context, tlsConfig *tls.Config) error {
	encrypted, err := c.encryptGSS()
	if err != nil {
		return err
	}
	if encrypted {
		tlsConfig = nil
	}
	if err := c.secure(ctx, tlsConfig); err != nil {
		return err
	}
	if _, err := c.netConn.Write(c.startupMessage()); err != nil {
		return err
	}

	policy, err := parseRequireAuth(c.config.RequireAuth)
	if err != nil {
		return err
	}
	auth := authenticator{
		ctx: ctx, conn: c, policy: policy, gssEncrypted: encrypted,
		private: encrypted || verifiesServer(tlsConfig) || c.local(),
	}
	asked := c.protocol
	if asked > Protocol30 {
		if err := c.foreignReply(); err != nil {
			return err
		}
	}
	c.loggingIn = true
	defer func() { c.loggingIn = false }()
	for i := range maxLoginMessages {
		kind, body, err := c.Receive()
		if err != nil {
			return err
		}
		switch kind {
		case MsgAuthentication:
			if err := auth.handle(body); err != nil {
				return err
			}
		case MsgBackendKeyData:
			if !c.cancelKey(body) {
				return violation("a BackendKeyData with a %d-byte cancel key under protocol %s, which allows %s",
					len(body)-4, c.protocol, c.protocol.cancelKeySizes())
			}
		case MsgErrorResponse:
			return startupError(asked, i, parseError(body))
		case MsgReadyForQuery:
			return auth.finish()
		case MsgNegotiateProtocol:
			// The server speaks an older minor version than asked for, and
			// offers the newest it does.
			if err := c.negotiate(body); err != nil {
				return err
			}
		default:
			return violation("the server sent %s before ReadyForQuery, during login", messageName(kind))
		}
	}
	return violation("more than %d messages before ReadyForQuery", maxLoginMessages)
}

// foreignReply checks that the first byte answering a startup packet that
// asked for more than 3.0 begins a message a server sends at startup. A
// server that shares its port with other protocols and tells them apart by
// the startup packet, as CockroachDB does, hands a version it does not know
// to another one, HTTP/2 in CockroachDB's case: that is a refusal of the
// version, and 3.0 is asked for once more.
func (c *Conn) foreignReply() error {
	if err := c.fill(1); err != nil {
		return err
	}
	switch c.rbuf[c.rpos] {
	case MsgAuthentication, MsgErrorResponse, MsgNegotiateProtocol:
		return nil
	}
	return &versionRefusal{asked: c.protocol, failure: &Error{
		Severity: "FATAL", Code: "08P01",
		Message: fmt.Sprintf("the server answered protocol %s with something other than PostgreSQL's protocol", c.protocol),
	}}
}

// startupError is the server's error answering the startup packet. As the
// first message, before any authentication, an error of protocol 08P01 or
// 0A000 to a packet asking for more than 3.0 is most likely a refusal of the
// version, by something in front of the server that knows only 3.0, such as
// PgBouncer before 1.24: it is a *versionRefusal, on which connectOnce asks
// once more, for 3.0. A current PostgreSQL offers 3.0 rather than refusing.
func startupError(asked ProtocolVersion, at int, failure *Error) error {
	if at == 0 && refusesProtocol(asked, failure) {
		return &versionRefusal{asked: asked, failure: failure}
	}
	return failure
}

// negotiate takes up the version a NegotiateProtocolVersion offers: the
// newest minor version the server speaks, which must be no newer than the one
// in force and no older than the oldest allowed. The names of options it did
// not recognise follow, and none are sent.
//
// An offer of the version already in force changes nothing and is taken as
// such. The protocol sends the message for an unrecognised option as well as
// for an older version, and poolers send it whatever they were asked for, or
// twice, their own and then the server's: refusing it refused a login pgx
// and libpq make through the same pooler.
func (c *Conn) negotiate(body []byte) error {
	if len(body) < 8 {
		return violation("a NegotiateProtocolVersion of %d bytes", len(body))
	}
	offered := ProtocolVersion(3<<16 | be32(body)&0xffff)
	switch {
	case offered > c.protocol:
		return violation("a NegotiateProtocolVersion offered protocol %s, asked for %s: an offer must not be newer than what was asked for",
			offered, c.protocol)
	case offered < c.config.minProtocol():
		return fmt.Errorf("%w: the server speaks protocol %s, and min_protocol_version is %s",
			ErrProtocolVersion, offered, c.config.minProtocol())
	}
	c.protocol = offered
	return nil
}

// cancelKey takes up the process ID and cancel key of a BackendKeyData, and
// reports whether they are well formed: a key of 4 bytes in protocol 3.0, of
// 4 to 256 in 3.2.
func (c *Conn) cancelKey(body []byte) bool {
	key := len(body) - 4
	if key < 4 || key > maxCancelKey || (c.protocol == Protocol30 && key != 4) {
		return false
	}
	c.pid, c.secret = be32(body), append([]byte(nil), body[4:]...)
	return true
}

// secure starts TLS, if it is to be used: at once with DirectTLS, or once
// the server has agreed to it.
func (c *Conn) secure(ctx context.Context, tlsConfig *tls.Config) error {
	if tlsConfig == nil {
		return nil
	}
	tlsConfig, keyLog, err := c.keyLog(tlsConfig)
	if err != nil {
		return err
	}
	if keyLog != nil {
		defer keyLog.Close()
	}
	if c.config.DirectTLS {
		err = c.directTLS(ctx, tlsConfig)
	} else {
		err = c.negotiateTLS(ctx, tlsConfig)
	}
	return err
}

// keyLog is tlsConfig writing its session keys to SSLKeyLogFile, and the
// file, which is closed once the handshake is over: every key TLS logs, it
// logs during the handshake. It is opened here, for each connection, rather
// than when the connection string is read, which opens nothing.
func (c *Conn) keyLog(tlsConfig *tls.Config) (*tls.Config, *os.File, error) {
	if c.config.SSLKeyLogFile == "" {
		return tlsConfig, nil, nil
	}
	file, err := os.OpenFile(c.config.SSLKeyLogFile, os.O_WRONLY|os.O_APPEND|os.O_CREATE, 0o600)
	if err != nil {
		return nil, nil, fmt.Errorf("caduceus/wire: opening sslkeylogfile: %w", err)
	}
	logged := tlsConfig.Clone()
	logged.KeyLogWriter = file
	return logged, file, nil
}

// directTLS starts TLS at once, with the ALPN protocol postgresql, by which
// the server knows it is not some other protocol's client, and refuses a
// server that does not answer with it.
func (c *Conn) directTLS(ctx context.Context, tlsConfig *tls.Config) error {
	direct := tlsConfig.Clone()
	direct.NextProtos = []string{alpnProtocol}
	secured, err := c.handshake(ctx, direct)
	if err != nil {
		return err
	}
	c.netConn = secured
	if secured.ConnectionState().NegotiatedProtocol != alpnProtocol {
		return fmt.Errorf("%w: the server did not answer with ALPN %s", ErrTLSRefused, alpnProtocol)
	}
	return nil
}

// negotiateTLS asks for encryption before anything else is sent, so that no
// credential and no setting crosses in the clear when encryption is available.
func (c *Conn) negotiateTLS(ctx context.Context, config *tls.Config) error {
	request := binary.BigEndian.AppendUint32(binary.BigEndian.AppendUint32(nil, 8), sslRequestCode)
	if _, err := c.netConn.Write(request); err != nil {
		return err
	}
	// Exactly one byte, from the connection itself: anything buffered here could
	// belong to the TLS handshake.
	var answer [1]byte
	if _, err := io.ReadFull(c.netConn, answer[:]); err != nil {
		return err
	}
	switch answer[0] {
	case 'S':
		secured, err := c.handshake(ctx, config)
		if err != nil {
			return err
		}
		c.netConn = secured
		return nil
	case 'N':
		return ErrTLSRefused
	}
	return violation("the server answered the TLS request with %s, where 'S' or 'N' is allowed", strconv.QuoteRune(rune(answer[0])))
}

// handshake runs TLS over the connection. With sslcertmode=require it fails
// with ErrSSLCertMode unless the server asked for a client certificate, which
// it can only do during the handshake.
func (c *Conn) handshake(ctx context.Context, config *tls.Config) (*tls.Conn, error) {
	asked := false
	if c.config.SSLCertMode == "require" {
		config = config.Clone()
		certificates := config.Certificates
		config.GetClientCertificate = func(*tls.CertificateRequestInfo) (*tls.Certificate, error) {
			asked = true
			if len(certificates) == 0 {
				return &tls.Certificate{}, nil
			}
			return &certificates[0], nil
		}
	}
	secured := tls.Client(c.netConn, config)
	if err := secured.HandshakeContext(ctx); err != nil {
		return nil, err
	}
	if c.config.SSLCertMode == "require" && !asked {
		return nil, ErrSSLCertMode
	}
	return secured, nil
}

func (c *Conn) startupMessage() []byte {
	body := binary.BigEndian.AppendUint32(make([]byte, 4, 256), uint32(c.protocol))
	body = AppendString(AppendString(body, "user"), c.config.User)
	body = AppendString(AppendString(body, "database"), c.config.Database)

	// In a fixed order, so two connections never differ by map iteration.
	names := make([]string, 0, len(c.config.RuntimeParams))
	for name := range c.config.RuntimeParams {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		body = AppendString(AppendString(body, name), c.config.RuntimeParams[name])
	}
	body = append(body, 0)
	binary.BigEndian.PutUint32(body, uint32(len(body)))
	return body
}

// authenticator answers the server's authentication requests, within what
// require_auth and channel_binding allow.
type authenticator struct {
	ctx      context.Context
	conn     *Conn
	scram    *scramClient
	gss      GSS
	verified bool
	policy   authPolicy
	// asked is a method asked for, and bound a SCRAM bound to the TLS
	// connection.
	asked bool
	bound bool
	// oauth is an OAUTHBEARER exchange begun.
	oauth bool
	// gssEncrypted is a connection encrypted with GSSAPI, whose context
	// the server takes as the login: it asks for nothing, and that is gss.
	gssEncrypted bool
	// private is a connection no one between client and server can read or
	// answer for the server: encrypted by GSSAPI, TLS whose certificate is
	// verified, a Unix socket, or loopback.
	private bool
}

// verifiesServer reports whether TLS under config checks the server's
// certificate: by crypto/tls, or by hand where verify-ca or a verify-full
// without SNI sets VerifyPeerCertificate.
func verifiesServer(config *tls.Config) bool {
	return config != nil && (!config.InsecureSkipVerify || config.VerifyPeerCertificate != nil)
}

// local reports whether the connection is a Unix socket or to loopback,
// where there is no one between client and server.
func (c *Conn) local() bool {
	switch addr := c.netConn.RemoteAddr().(type) {
	case *net.UnixAddr:
		return true
	case *net.TCPAddr:
		return addr.IP.IsLoopback()
	}
	return false
}

// requireBinding reports whether channel_binding is require.
func (a *authenticator) requireBinding() bool {
	return a.conn.config.ChannelBinding == "require"
}

// password checks that the server may ask for the password as method, in
// the clear or hashed with MD5, before it is sent.
func (a *authenticator) password(method string) error {
	return a.method(method)
}

// method checks that the server may ask for method, one that does not bind
// to the TLS connection.
func (a *authenticator) method(method string) error {
	a.asked = true
	if err := a.policy.check(method); err != nil {
		return err
	}
	if a.requireBinding() {
		return ErrChannelBinding
	}
	return nil
}

// authenticated checks a login the server has declared done: one that
// asked for nothing must be allowed to, and a binding required was made.
func (a *authenticator) authenticated() error {
	if !a.asked {
		if err := a.policy.check(a.silentMethod()); err != nil {
			return err
		}
	}
	if a.requireBinding() && !a.bound {
		return ErrChannelBinding
	}
	return nil
}

// silentMethod is what a login that asked for nothing was: gss, over a
// connection whose GSSAPI encryption authenticated it, and none otherwise.
func (a *authenticator) silentMethod() string {
	if a.gssEncrypted {
		return "gss"
	}
	return "none"
}

func (a *authenticator) handle(body []byte) error {
	if len(body) < 4 {
		return violation("an Authentication message of %d bytes", len(body))
	}
	code, data := be32(body), body[4:]
	switch code {
	case authOK:
		return a.authenticated()
	case authCleartext:
		if err := a.password("password"); err != nil {
			return err
		}
		if !a.private && a.conn.config.RequireAuth == "" {
			// Under the default sslmode=prefer, someone in the path can
			// refuse TLS, or offer a certificate of their own, and then ask
			// for the password in the clear. A server that wants it so is
			// allowed by naming the method in require_auth.
			return ErrCleartextPassword
		}
		return a.send(AppendString(nil, a.conn.config.Password))
	case authMD5:
		if len(data) != 4 {
			return violation("an MD5 password request with a %d-byte salt, where 4 is allowed", len(data))
		}
		if err := a.password("md5"); err != nil {
			return err
		}
		return a.send(AppendString(nil, md5Response(a.conn.config.User, a.conn.config.Password, data)))
	case authSASL:
		return a.beginSASL(data)
	case authGSS:
		return a.beginGSS("gss")
	case authSSPI:
		return a.beginGSS("sspi")
	case authGSSContinue:
		return a.continueGSS(data)
	case authSASLContinue:
		return a.continueSASL(data)
	case authSASLFinal:
		return a.finishSCRAM(data)
	}
	return ErrAuthMethod
}

// finish checks the login ended in a state the connection can be used from.
// A server that began SCRAM and then declared success without proving it knew
// the verifier has not authenticated itself.
func (a *authenticator) finish() error {
	if a.scram != nil && !a.verified {
		return ErrSCRAM
	}
	return nil
}

func (a *authenticator) send(body []byte) error {
	message, mark := StartMessage(nil, 'p')
	_, err := a.conn.netConn.Write(FinishMessage(append(message, body...), mark))
	return err
}

// beginSASL begins SCRAM where the server offers it, and OAUTHBEARER where
// that is all it offers.
func (a *authenticator) beginSASL(mechanisms []byte) error {
	if !offersSCRAM(mechanisms) && offersMechanism(mechanisms, oauthMechanism) {
		return a.beginOAuth()
	}
	a.asked = true
	if err := a.policy.check("scram-sha-256"); err != nil {
		return err
	}
	return a.beginSCRAM(mechanisms)
}

// continueSASL is the server's next step in whichever exchange is begun.
func (a *authenticator) continueSASL(data []byte) error {
	if a.oauth {
		return a.refusedOAuth(data)
	}
	return a.continueSCRAM(data)
}

// beginSCRAM begins SCRAM with the mechanism scramMechanisms picks.
func (a *authenticator) beginSCRAM(mechanisms []byte) error {
	binding := a.conn.serverEndPoint()
	mechanism, header, err := scramMechanisms(mechanisms, binding, a.conn.config.ChannelBinding)
	if err != nil {
		return err
	}
	a.scram = &scramClient{password: a.conn.config.Password, header: header}
	if mechanism == scramPlusMechanism {
		a.scram.binding, a.bound = binding, true
	}
	first, err := a.scram.first()
	if err != nil {
		return err
	}
	body := AppendString(nil, mechanism)
	body = AppendInt32(body, int32(len(first)))
	return a.send(append(body, first...))
}

func (a *authenticator) continueSCRAM(challenge []byte) error {
	if a.scram == nil {
		return violation("an AuthenticationSASLContinue with no SASL exchange begun")
	}
	final, err := a.scram.final(challenge)
	if err != nil {
		return err
	}
	return a.send(final)
}

func (a *authenticator) finishSCRAM(signature []byte) error {
	if a.scram == nil {
		return violation("an AuthenticationSASLFinal with no SASL exchange begun")
	}
	if err := a.scram.verify(signature); err != nil {
		return err
	}
	a.verified = true
	return nil
}

// scramMechanisms picks the mechanism and its GS2 header: SCRAM-SHA-256-PLUS,
// bound to the TLS connection, where there is TLS (binding is its
// tls-server-end-point), the server offers it and channel_binding allows it;
// SCRAM-SHA-256 otherwise, its header saying whether the client could have
// bound it, so that a server whose offer of PLUS was struck out on the way can
// tell. channel_binding=require refuses SCRAM-SHA-256 before anything is
// sent.
func scramMechanisms(offered, binding []byte, channelBinding string) (string, string, error) {
	usable := channelBinding != "disable" && binding != nil
	plus := usable && offersMechanism(offered, scramPlusMechanism)
	switch {
	case plus:
		return scramPlusMechanism, "p=tls-server-end-point,,", nil
	case channelBinding == "require":
		return "", "", ErrChannelBinding
	case !offersMechanism(offered, scramMechanism):
		return "", "", ErrAuthMethod
	case usable:
		return scramMechanism, "y,,", nil
	}
	return scramMechanism, "n,,", nil
}

// offersMechanism reports whether a NUL-separated list names a mechanism.
func offersMechanism(list []byte, want string) bool {
	for len(list) > 0 {
		name, rest, ok := cutString(list)
		if !ok || name == "" {
			return false
		}
		if name == want {
			return true
		}
		list = rest
	}
	return false
}

// md5Response is PostgreSQL's MD5 password exchange: the stored hash, hashed
// again with a salt the server chose for this connection.
func md5Response(user, password string, salt []byte) string {
	inner := md5.Sum([]byte(password + user))
	outer := md5.Sum(append([]byte(hex.EncodeToString(inner[:])), salt...))
	return "md5" + hex.EncodeToString(outer[:])
}
