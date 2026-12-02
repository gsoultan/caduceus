// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"crypto/tls"
	"crypto/x509"
	"encoding/binary"
	"errors"
	"fmt"
	"net"
)

// wantedCaps are the capabilities the driver asks for, of those the server
// offers.
const wantedCaps = clientLongPassword | clientLongFlag | clientProtocol41 |
	clientTransactions | clientSecureConnection | clientMultiResults |
	clientPSMultiResults | clientPluginAuth | clientPluginAuthLenencClientData |
	clientDeprecateEOF

func (c *Conn) login(ctx context.Context) error {
	p, err := c.readPacket()
	if err != nil {
		return err
	}
	if firstByte(p) == headerErr {
		return parseError(p)
	}
	h, err := parseHandshake(p)
	if err != nil {
		return err
	}
	c.connectionID, c.serverVersion, c.mariaDB = h.connectionID, h.serverVersion(), h.mariaDB()
	if h.caps&clientProtocol41 == 0 || h.caps&clientSecureConnection == 0 {
		return errors.New("mysql: the server is older than 4.1, which this driver does not speak")
	}
	c.caps = c.clientCaps(h.caps)
	if err := c.startTLS(ctx, h); err != nil {
		return err
	}
	plugin := h.plugin
	if plugin == "" {
		plugin = pluginNative
	}
	answer, err := c.authAnswer(plugin, h.nonce)
	if err != nil {
		return err
	}
	if err := c.writePacket(c.handshakeResponse(plugin, answer)); err != nil {
		return err
	}
	return c.authenticate(plugin, h.nonce)
}

func (c *Conn) clientCaps(server uint32) uint32 {
	caps := wantedCaps
	if c.config.Database != "" {
		caps |= clientConnectWithDB
	}
	if c.config.MultiStatements {
		caps |= clientMultiStatements
	}
	if c.config.FoundRows {
		caps |= clientFoundRows
	}
	if c.config.TLSMode.wanted() && server&clientSSL != 0 {
		caps |= clientSSL
	}
	return caps & server
}

func (c *Conn) startTLS(ctx context.Context, h handshake) error {
	if c.caps&clientSSL == 0 {
		if c.config.TLSMode.required() {
			return errors.New("mysql: TLS required, and the server does not offer it")
		}
		return nil
	}
	if err := c.writePacket(c.loginHeader(c.wbuf[:4])); err != nil {
		return err
	}
	// Nothing may follow the handshake before TLS begins. Bytes already read
	// past it came over the plain connection, and were once read afterwards
	// as if TLS had carried them: someone on the path could append a forged
	// OK and be logged in, whatever the certificate checks said.
	if c.w != c.r {
		return c.fail(errors.New("mysql: the server sent data before the TLS handshake"))
	}
	c.r, c.w = 0, 0
	tlsConn := tls.Client(c.netConn, c.tlsConfig())
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("mysql: TLS handshake: %w", err)
	}
	c.netConn = tlsConn
	return nil
}

func (c *Conn) tlsConfig() *tls.Config {
	config := c.config.TLS
	if config == nil {
		config = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		config = config.Clone()
	}
	if config.ServerName == "" && c.config.Network != "unix" {
		if host, _, err := net.SplitHostPort(c.config.Address); err == nil {
			config.ServerName = host
		}
	}
	switch c.config.TLSMode {
	case TLSPreferred, TLSRequired:
		if c.config.TLS == nil {
			config.InsecureSkipVerify = true
		}
	case TLSVerifyCA:
		config.InsecureSkipVerify = true
		config.VerifyConnection = verifyChain(config.RootCAs)
	}
	return config
}

// verifyChain checks the server's certificate chains to a root, without
// checking whom it names.
func verifyChain(roots *x509.CertPool) func(tls.ConnectionState) error {
	return func(state tls.ConnectionState) error {
		if len(state.PeerCertificates) == 0 {
			return errors.New("mysql: the server sent no certificate")
		}
		intermediates := x509.NewCertPool()
		for _, cert := range state.PeerCertificates[1:] {
			intermediates.AddCert(cert)
		}
		_, err := state.PeerCertificates[0].Verify(x509.VerifyOptions{Roots: roots, Intermediates: intermediates})
		return err
	}
}

// loginHeader appends the fields the SSL request and the handshake response
// begin with: capabilities, the largest packet, the collation and 23 zeros.
func (c *Conn) loginHeader(b []byte) []byte {
	b = binary.LittleEndian.AppendUint32(b, c.caps)
	b = binary.LittleEndian.AppendUint32(b, uint32(min(c.maxPacket, maxPacketSize)))
	b = append(b, c.config.collation())
	return append(b, make([]byte, 23)...)
}

func (c *Conn) handshakeResponse(plugin string, answer []byte) []byte {
	b := c.loginHeader(c.wbuf[:4])
	b = append(append(b, c.config.User...), 0)
	if c.caps&clientPluginAuthLenencClientData != 0 {
		b = appendLenencBytes(b, answer)
	} else {
		b = append(append(b, byte(len(answer))), answer...)
	}
	if c.caps&clientConnectWithDB != 0 {
		b = append(append(b, c.config.Database...), 0)
	}
	if c.caps&clientPluginAuth != 0 {
		b = append(append(b, plugin...), 0)
	}
	return b
}
