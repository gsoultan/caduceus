// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"bytes"
	"errors"
	"fmt"
)

// authAnswer is the first answer a plugin gives to the server's nonce.
func (c *Conn) authAnswer(plugin string, nonce []byte) ([]byte, error) {
	switch plugin {
	case pluginNative:
		return scrambleNative(nonce, c.config.Password), nil
	case pluginCachingSHA2:
		return scrambleSHA256(nonce, c.config.Password), nil
	case pluginSHA256:
		return c.fullAnswer(nonce, true)
	case pluginCleartext:
		if !c.config.AllowCleartextPasswords {
			return nil, errors.New("mysql: the server asks for the password in cleartext; set AllowCleartextPasswords to permit it")
		}
		if !c.secure() {
			return nil, errors.New("mysql: the server asks for the password in cleartext, which is refused without TLS")
		}
		return append([]byte(c.config.Password), 0), nil
	}
	return nil, fmt.Errorf("mysql: unsupported authentication plugin %q", plugin)
}

// secure reports whether the password may cross the connection as it is: over
// TLS, or a Unix socket, which never leaves the host.
func (c *Conn) secure() bool { return c.caps&clientSSL != 0 || c.config.Network == "unix" }

// fullAnswer is the password itself, for a secure connection, or the password
// encrypted with the server's RSA key. ask is set when the key may be asked
// for in the answer itself, as sha256_password allows by answering 0x01.
func (c *Conn) fullAnswer(nonce []byte, ask bool) ([]byte, error) {
	if c.config.Password == "" {
		return []byte{0}, nil
	}
	if c.secure() {
		return append([]byte(c.config.Password), 0), nil
	}
	if key := c.config.ServerPublicKey; key != nil {
		return encryptPassword(nonce, c.config.Password, key)
	}
	if !c.config.AllowPublicKeyRetrieval {
		return nil, errors.New("mysql: logging in without TLS needs the server's public key: use TLS, set ServerPublicKey, or set AllowPublicKeyRetrieval")
	}
	c.keyAsked = true
	if ask {
		return []byte{1}, nil
	}
	return nil, nil
}

// authenticate reads the server's replies to the handshake response until it
// accepts or refuses the login.
func (c *Conn) authenticate(plugin string, nonce []byte) error {
	for {
		p, err := c.readPacket()
		if err != nil {
			return err
		}
		switch firstByte(p) {
		case headerOK:
			if ok, valid := parseOK(p); valid {
				c.status = ok.status
			}
			return nil
		case headerErr:
			return parseError(p)
		case headerEOF:
			plugin, nonce, err = c.switchPlugin(p)
		case headerAuthMore:
			err = c.moreData(plugin, nonce, p[1:])
		default:
			return c.fail(ErrMalformed)
		}
		if err != nil {
			return err
		}
	}
}

// switchPlugin answers an AuthSwitchRequest: the plugin to use instead, and a
// new nonce for it.
func (c *Conn) switchPlugin(p []byte) (string, []byte, error) {
	rest := p[1:]
	end := bytes.IndexByte(rest, 0)
	if end < 0 {
		return "", nil, c.fail(ErrMalformed)
	}
	plugin := string(rest[:end])
	nonce := append([]byte(nil), bytes.TrimRight(rest[end+1:], "\x00")...)
	answer, err := c.authAnswer(plugin, nonce)
	if err != nil {
		return "", nil, err
	}
	return plugin, nonce, c.writePacket(append(c.wbuf[:4], answer...))
}

// moreData answers what a plugin sends after its first answer.
func (c *Conn) moreData(plugin string, nonce, data []byte) error {
	switch {
	case plugin == pluginCachingSHA2 && len(data) == 1 && data[0] == 3:
		return nil // fast authentication succeeded; the OK follows
	case plugin == pluginCachingSHA2 && len(data) == 1 && data[0] == 4:
		return c.fullLogin(nonce)
	case plugin == pluginCachingSHA2 || plugin == pluginSHA256:
		// The server's public key, asked for with 0x02 or 0x01. One the client
		// did not ask for is refused: the password used to be encrypted to any
		// key a server sent, so whoever stood between the two could send their
		// own and read the password, whatever AllowPublicKeyRetrieval said.
		if !c.keyAsked {
			return c.fail(errors.New("mysql: the server sent a public key the client did not ask for"))
		}
		c.keyAsked = false
		encrypted, err := encryptPassword(nonce, c.config.Password, data)
		if err != nil {
			return err
		}
		return c.writePacket(append(c.wbuf[:4], encrypted...))
	}
	return c.fail(ErrMalformed)
}

// fullLogin answers caching_sha2_password's request for the whole password,
// which it makes when the server has no cached hash for the account.
func (c *Conn) fullLogin(nonce []byte) error {
	answer, err := c.fullAnswer(nonce, false)
	if err != nil {
		return err
	}
	if answer == nil {
		answer = []byte{2} // ask for the server's public key
	}
	return c.writePacket(append(c.wbuf[:4], answer...))
}
