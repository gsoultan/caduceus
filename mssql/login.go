// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import (
	"context"
	"crypto/tls"
	"encoding/binary"
	"errors"
	"fmt"
	"os"
)

// login7 builds the LOGIN7 message.
func (c *Conn) login7() []byte {
	cfg := c.config
	host, _ := os.Hostname()
	strs := []string{
		host,         // HostName
		cfg.User,     // UserName
		cfg.Password, // Password
		cfg.AppName,  // AppName
		cfg.Host,     // ServerName
		"",           // Unused / extension
		"caduceus",   // CltIntName
		"",           // Language
		cfg.Database, // Database
	}
	const fixed = 94
	b := c.message()
	start := len(b)
	b = append(b, make([]byte, fixed)...)
	h := b[start:]
	binary.LittleEndian.PutUint32(h[4:], tdsVersion)
	binary.LittleEndian.PutUint32(h[8:], uint32(cfg.packetSize()))
	binary.LittleEndian.PutUint32(h[12:], 0x01000000) // client program version
	binary.LittleEndian.PutUint32(h[16:], uint32(os.Getpid()))
	h[24] = 0xe0 // USE_DB, INIT_DB_FATAL, SET_LANG
	h[25] = 0x03 // INIT_LANG_FATAL, ODBC
	h[26] = 0
	h[27] = 0
	binary.LittleEndian.PutUint32(h[32:], 0x0409) // LCID
	offset := fixed
	pos := 36
	for i, s := range strs {
		n := ucs2Len(s)
		binary.LittleEndian.PutUint16(b[start+pos:], uint16(offset))
		binary.LittleEndian.PutUint16(b[start+pos+2:], uint16(n))
		pos += 4
		before := len(b)
		b = appendUCS2(b, s)
		if i == 2 {
			obfuscate(b[before:])
		}
		offset += len(b) - before
	}
	// ClientID (6 bytes) at 72, then SSPI, AtchDBFile and ChangePassword,
	// all empty, at the current offset, and SSPILong.
	pos = 78
	for range 3 {
		binary.LittleEndian.PutUint16(b[start+pos:], uint16(offset))
		pos += 4
	}
	binary.LittleEndian.PutUint32(b[start:], uint32(len(b)-start))
	return b
}

// obfuscate scrambles a UTF-16 password as LOGIN7 carries it: each byte's
// nibbles swapped, then XORed with 0xA5. It is not encryption, which is why
// the login always goes over TLS unless EncryptOff says otherwise.
func obfuscate(b []byte) {
	for i, v := range b {
		b[i] = (v<<4 | v>>4) ^ 0xa5
	}
}

// login runs PRELOGIN, TLS as negotiated, and LOGIN7.
func (c *Conn) login(ctx context.Context) error {
	encryption, err := c.prelogin()
	if err != nil {
		return err
	}
	full := false
	switch {
	case c.config.Encrypt == EncryptOff && encryption == encryptNotSup:
	case encryption == encryptNotSup:
		return errors.New("mssql: the server does not support encryption; set encrypt=disable to log in without it")
	case c.config.Encrypt == EncryptOff:
		return errors.New("mssql: the server requires encryption, and encrypt=disable refuses it")
	case encryption == encryptOn || encryption == encryptReq || c.config.Encrypt == EncryptOn:
		full = true
	}
	tlsUsed := !(c.config.Encrypt == EncryptOff)
	if tlsUsed {
		if err := c.startTLS(ctx); err != nil {
			return err
		}
	}
	if err := c.send(packetLogin7, c.login7()); err != nil {
		return err
	}
	if tlsUsed && !full {
		// The login alone is encrypted: the reply comes in the clear.
		c.netConn = c.raw
	}
	return c.loginReply()
}

func (c *Conn) startTLS(ctx context.Context) error {
	config := c.config.TLS
	if config == nil {
		config = &tls.Config{MinVersion: tls.VersionTLS12}
	} else {
		config = config.Clone()
	}
	if config.ServerName == "" {
		config.ServerName = c.config.Host
	}
	if c.config.TrustServerCertificate {
		config.InsecureSkipVerify = true
	}
	// SQL Server's own certificate negotiation needs TLS 1.2 at most over
	// the PRELOGIN framing in older versions; TLS 1.3 works from 2022.
	shim := &tlsShim{Conn: c.raw, handshaking: true}
	tlsConn := tls.Client(shim, config)
	if err := tlsConn.HandshakeContext(ctx); err != nil {
		return fmt.Errorf("mssql: TLS handshake: %w", err)
	}
	shim.handshaking = false
	c.netConn = tlsConn
	return nil
}

// loginReply reads the reply to LOGIN7.
func (c *Conn) loginReply() error {
	c.startReading()
	var loginErr error
	acked := false
	for {
		c.mark = c.r
		token, err := c.u8()
		if err != nil {
			return err
		}
		switch token {
		case tokenLoginAck:
			if err := c.loginAck(); err != nil {
				return err
			}
			acked = true
		case tokenDone, tokenDoneProc, tokenDoneInProc:
			d, err := c.done()
			if err != nil {
				return err
			}
			if d.status&doneMore == 0 {
				if loginErr != nil {
					return loginErr
				}
				if !acked {
					return errors.New("mssql: the server ended the login without accepting it")
				}
				c.reading = false
				return nil
			}
		default:
			err := c.otherToken(token)
			var serverErr *Error
			if errors.As(err, &serverErr) {
				loginErr = errors.Join(loginErr, err)
				continue
			}
			if err != nil {
				return err
			}
		}
	}
}

func (c *Conn) loginAck() error {
	n, err := c.u16()
	if err != nil {
		return err
	}
	b, err := c.next(int(n))
	if err != nil {
		return err
	}
	if len(b) >= 4 {
		c.serverVersion = binary.BigEndian.Uint32(b[len(b)-4:])
	}
	return nil
}
