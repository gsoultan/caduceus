// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package gremlin

import (
	"bufio"
	"bytes"
	"crypto/rand"
	"crypto/sha1"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"strings"
)

// WebSocket opcodes.
const (
	opContinuation = 0x0
	opText         = 0x1
	opBinary       = 0x2
	opClose        = 0x8
	opPing         = 0x9
	opPong         = 0xa
)

// ErrProtocol is a reply that breaks the WebSocket or Gremlin protocol.
var ErrProtocol = errors.New("gremlin: protocol error")

// ErrTooLarge is a message over the configured limit.
var ErrTooLarge = errors.New("gremlin: message too large")

// CloseError is the server closing the WebSocket.
type CloseError struct {
	Code   int
	Reason string
}

func (e *CloseError) Error() string {
	if e.Reason == "" {
		return fmt.Sprintf("gremlin: the server closed the connection (%d)", e.Code)
	}
	return fmt.Sprintf("gremlin: the server closed the connection (%d): %s", e.Code, e.Reason)
}

// websocketGUID is RFC 6455's.
const websocketGUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"

// upgradeHeaders sets the WebSocket upgrade's headers on req and returns
// its key.
func upgradeHeaders(req *http.Request) (string, error) {
	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return "", err
	}
	key := base64.StdEncoding.EncodeToString(nonce[:])
	req.Header.Set("Upgrade", "websocket")
	req.Header.Set("Connection", "Upgrade")
	req.Header.Set("Sec-WebSocket-Key", key)
	req.Header.Set("Sec-WebSocket-Version", "13")
	return key, nil
}

// handshake upgrades conn to a WebSocket with req, which upgradeHeaders
// prepared with key.
func handshake(conn net.Conn, r *bufio.Reader, req *http.Request, key string) error {
	if err := req.Write(conn); err != nil {
		return err
	}
	resp, err := http.ReadResponse(r, req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusSwitchingProtocols {
		body, _ := io.ReadAll(io.LimitReader(resp.Body, 1024))
		msg := strings.TrimSpace(string(body))
		if resp.StatusCode == http.StatusUnauthorized || resp.StatusCode == http.StatusForbidden {
			return &Error{Code: resp.StatusCode, Message: "the server refused the connection: " + trim(msg)}
		}
		return fmt.Errorf("the server answered the upgrade with HTTP %d %s", resp.StatusCode, trim(msg))
	}
	sum := sha1.Sum([]byte(key + websocketGUID))
	if resp.Header.Get("Sec-WebSocket-Accept") != base64.StdEncoding.EncodeToString(sum[:]) ||
		!strings.EqualFold(resp.Header.Get("Upgrade"), "websocket") {
		return fmt.Errorf("%w: the server's upgrade does not match the request", ErrProtocol)
	}
	return nil
}

// writeFrame writes one masked frame, as a client must.
func writeFrame(w io.Writer, buf []byte, op byte, payload []byte) ([]byte, error) {
	b := buf[:0]
	b = append(b, 0x80|op)
	n := len(payload)
	switch {
	case n < 126:
		b = append(b, 0x80|byte(n))
	case n <= 0xffff:
		b = append(b, 0x80|126)
		b = binary.BigEndian.AppendUint16(b, uint16(n))
	default:
		b = append(b, 0x80|127)
		b = binary.BigEndian.AppendUint64(b, uint64(n))
	}
	var mask [4]byte
	if _, err := rand.Read(mask[:]); err != nil {
		return buf, err
	}
	b = append(b, mask[:]...)
	start := len(b)
	b = append(b, payload...)
	for i := range n {
		b[start+i] ^= mask[i&3]
	}
	_, err := w.Write(b)
	if cap(b) > 1<<20 {
		b = nil
	}
	return b, err
}

// frame is one frame's header.
type frame struct {
	fin    bool
	op     byte
	length uint64
}

func readFrameHeader(r *bufio.Reader) (frame, error) {
	var h [2]byte
	if _, err := io.ReadFull(r, h[:]); err != nil {
		return frame{}, err
	}
	f := frame{fin: h[0]&0x80 != 0, op: h[0] & 0x0f, length: uint64(h[1] & 0x7f)}
	if h[0]&0x70 != 0 {
		return f, fmt.Errorf("%w: reserved bits set", ErrProtocol)
	}
	if h[1]&0x80 != 0 {
		return f, fmt.Errorf("%w: a masked frame from the server", ErrProtocol)
	}
	switch f.length {
	case 126:
		var b [2]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		f.length = uint64(binary.BigEndian.Uint16(b[:]))
	case 127:
		var b [8]byte
		if _, err := io.ReadFull(r, b[:]); err != nil {
			return f, err
		}
		f.length = binary.BigEndian.Uint64(b[:])
	}
	if f.op >= opClose && (f.length > 125 || !f.fin) {
		return f, fmt.Errorf("%w: a bad control frame", ErrProtocol)
	}
	return f, nil
}

// readMessage reads one data message, answering pings, counting pongs
// and handling a close along the way.
func (c *Conn) readMessage() ([]byte, error) {
	var msg []byte
	started := false
	for {
		f, err := readFrameHeader(c.in)
		if err != nil {
			return nil, err
		}
		switch f.op {
		case opPing, opPong, opClose:
			payload := make([]byte, f.length)
			if _, err := io.ReadFull(c.in, payload); err != nil {
				return nil, err
			}
			switch f.op {
			case opPing:
				if c.out, err = writeFrame(c.conn, c.out, opPong, payload); err != nil {
					return nil, err
				}
			case opPong:
				c.pongs++
			case opClose:
				ce := &CloseError{Code: 1005}
				if len(payload) >= 2 {
					ce.Code = int(binary.BigEndian.Uint16(payload))
					ce.Reason = trim(string(payload[2:]))
				}
				_, _ = writeFrame(c.conn, nil, opClose, payload[:min(len(payload), 2)])
				return nil, ce
			}
			continue
		case opText, opBinary:
			if started {
				return nil, fmt.Errorf("%w: a new message inside a fragmented one", ErrProtocol)
			}
			started = true
		case opContinuation:
			if !started {
				return nil, fmt.Errorf("%w: a continuation with no message", ErrProtocol)
			}
		default:
			return nil, fmt.Errorf("%w: unknown opcode %d", ErrProtocol, f.op)
		}
		if f.length > uint64(c.config.maxMessageSize()-int64(len(msg))) {
			return nil, ErrTooLarge
		}
		// Grow as the bytes arrive, never trusting the length with memory.
		buf := bytes.NewBuffer(msg)
		if n, err := buf.ReadFrom(io.LimitReader(c.in, int64(f.length))); err != nil {
			return nil, err
		} else if uint64(n) != f.length {
			return nil, io.ErrUnexpectedEOF
		}
		msg = buf.Bytes()
		if f.fin {
			return msg, nil
		}
	}
}
