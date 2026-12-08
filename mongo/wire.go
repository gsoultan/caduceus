// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"bytes"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// The opcodes caduceus speaks: OP_MSG for every command, OP_COMPRESSED around
// it once zlib is agreed.
const (
	opCompressed int32 = 2012
	opMsg        int32 = 2013
)

// OP_MSG flag bits.
const (
	flagChecksumPresent uint32 = 1 << 0
	flagMoreToCome      uint32 = 1 << 1
	flagExhaustAllowed  uint32 = 1 << 16
)

const (
	compressorNoop byte = 0
	compressorZlib byte = 2
)

// headerLen is the standard message header: length, requestID, responseTo,
// opCode.
const headerLen = 16

// ErrProtocol wraps a reply caduceus could not read.
var ErrProtocol = errors.New("mongo: protocol error")

// sequence is an OP_MSG document sequence (kind 1 section): a command's
// documents, such as an insert's, sent beside its body rather than inside it.
type sequence struct {
	identifier string
	docs       [][]byte
}

// appendMsg appends an OP_MSG with the body and sequences.
func appendMsg(dst []byte, requestID int32, flags uint32, body []byte, seqs []sequence) []byte {
	start := len(dst)
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(requestID))
	dst = binary.LittleEndian.AppendUint32(dst, 0)
	dst = binary.LittleEndian.AppendUint32(dst, uint32(opMsg))
	dst = binary.LittleEndian.AppendUint32(dst, flags)
	dst = append(dst, 0)
	dst = append(dst, body...)
	for _, s := range seqs {
		dst = append(dst, 1)
		sizeAt := len(dst)
		dst = binary.LittleEndian.AppendUint32(dst, 0)
		dst = append(append(dst, s.identifier...), 0)
		for _, d := range s.docs {
			dst = append(dst, d...)
		}
		binary.LittleEndian.PutUint32(dst[sizeAt:], uint32(len(dst)-sizeAt))
	}
	binary.LittleEndian.PutUint32(dst[start:], uint32(len(dst)-start))
	return dst
}

// compressMsg wraps a whole message (header included) in OP_COMPRESSED with zlib.
func compressMsg(msg []byte, level int) ([]byte, error) {
	var buf bytes.Buffer
	buf.Write(make([]byte, headerLen+9))
	w, err := zlib.NewWriterLevel(&buf, level)
	if err != nil {
		return nil, err
	}
	if _, err := w.Write(msg[headerLen:]); err != nil {
		return nil, err
	}
	if err := w.Close(); err != nil {
		return nil, err
	}
	out := buf.Bytes()
	binary.LittleEndian.PutUint32(out[0:], uint32(len(out)))
	copy(out[4:12], msg[4:12])
	binary.LittleEndian.PutUint32(out[12:], uint32(opCompressed))
	binary.LittleEndian.PutUint32(out[16:], binary.LittleEndian.Uint32(msg[12:16]))
	binary.LittleEndian.PutUint32(out[20:], uint32(len(msg)-headerLen))
	out[24] = compressorZlib
	return out, nil
}

// reply is a decoded OP_MSG reply.
type reply struct {
	responseTo int32
	flags      uint32
	body       bson.Raw
	// seqs are any document sequences the server sent, which it does only
	// when asked to.
	seqs []sequence
}

// readMessage reads one whole message, at most maxSize bytes, into buf.
func readMessage(r io.Reader, buf []byte, maxSize int) ([]byte, error) {
	var head [4]byte
	if _, err := io.ReadFull(r, head[:]); err != nil {
		return nil, err
	}
	n := int(int32(binary.LittleEndian.Uint32(head[:])))
	if n < headerLen || n > maxSize {
		return nil, fmt.Errorf("%w: message length %d (limit %d)", ErrProtocol, n, maxSize)
	}
	if cap(buf) < n {
		buf = make([]byte, n)
	}
	buf = buf[:n]
	copy(buf, head[:])
	if _, err := io.ReadFull(r, buf[4:]); err != nil {
		return nil, err
	}
	return buf, nil
}

// parseReply decodes a message read by readMessage: OP_MSG, or OP_COMPRESSED
// around one.
func parseReply(msg []byte, maxSize int) (*reply, error) {
	op := int32(binary.LittleEndian.Uint32(msg[12:]))
	responseTo := int32(binary.LittleEndian.Uint32(msg[8:]))
	body := msg[headerLen:]
	if op == opCompressed {
		if len(body) < 9 {
			return nil, fmt.Errorf("%w: short OP_COMPRESSED", ErrProtocol)
		}
		op = int32(binary.LittleEndian.Uint32(body))
		size := int(int32(binary.LittleEndian.Uint32(body[4:])))
		compressor := body[8]
		if size < 0 || size > maxSize {
			return nil, fmt.Errorf("%w: uncompressed size %d", ErrProtocol, size)
		}
		switch compressor {
		case compressorNoop:
			body = body[9:]
		case compressorZlib:
			// Deflate grows at most 1032 times as it inflates: a claim past
			// that is false, and would allocate up to maxSize for nothing.
			if uint64(size) > 1032*uint64(len(body)-9)+64 {
				return nil, fmt.Errorf("%w: uncompressed size %d from %d bytes", ErrProtocol, size, len(body)-9)
			}
			zr, err := zlib.NewReader(bytes.NewReader(body[9:]))
			if err != nil {
				return nil, fmt.Errorf("%w: zlib: %w", ErrProtocol, err)
			}
			out := make([]byte, size)
			if _, err := io.ReadFull(zr, out); err != nil {
				return nil, fmt.Errorf("%w: zlib: %w", ErrProtocol, err)
			}
			body = out
		default:
			return nil, fmt.Errorf("%w: compressor %d was not agreed", ErrProtocol, compressor)
		}
	}
	if op != opMsg {
		return nil, fmt.Errorf("%w: opcode %d", ErrProtocol, op)
	}
	if len(body) < 5 {
		return nil, fmt.Errorf("%w: short OP_MSG", ErrProtocol)
	}
	rep := &reply{responseTo: responseTo, flags: binary.LittleEndian.Uint32(body)}
	body = body[4:]
	if rep.flags&flagChecksumPresent != 0 {
		if len(body) < 4 {
			return nil, fmt.Errorf("%w: short checksum", ErrProtocol)
		}
		body = body[:len(body)-4]
	}
	for len(body) > 0 {
		kind := body[0]
		body = body[1:]
		switch kind {
		case 0:
			doc, rest, err := bson.ReadDocument(body)
			if err != nil {
				return nil, fmt.Errorf("%w: %w", ErrProtocol, err)
			}
			if rep.body != nil {
				return nil, fmt.Errorf("%w: two bodies", ErrProtocol)
			}
			rep.body, body = doc, rest
		case 1:
			if len(body) < 4 {
				return nil, fmt.Errorf("%w: short sequence", ErrProtocol)
			}
			size := int(int32(binary.LittleEndian.Uint32(body)))
			if size < 5 || size > len(body) {
				return nil, fmt.Errorf("%w: sequence size %d", ErrProtocol, size)
			}
			sec := body[4:size]
			body = body[size:]
			i := bytes.IndexByte(sec, 0)
			if i < 0 {
				return nil, fmt.Errorf("%w: unterminated sequence identifier", ErrProtocol)
			}
			s := sequence{identifier: string(sec[:i])}
			sec = sec[i+1:]
			for len(sec) > 0 {
				doc, rest, err := bson.ReadDocument(sec)
				if err != nil {
					return nil, fmt.Errorf("%w: %w", ErrProtocol, err)
				}
				s.docs = append(s.docs, doc)
				sec = rest
			}
			rep.seqs = append(rep.seqs, s)
		default:
			return nil, fmt.Errorf("%w: section kind %d", ErrProtocol, kind)
		}
	}
	if rep.body == nil {
		return nil, fmt.Errorf("%w: no body", ErrProtocol)
	}
	return rep, nil
}

// uncompressible are the commands the compression spec forbids compressing,
// so that a password never goes through a compressor.
var uncompressible = map[string]bool{
	"hello": true, "ismaster": true, "isMaster": true, "saslStart": true, "saslContinue": true,
	"getnonce": true, "authenticate": true, "createUser": true, "updateUser": true,
	"copydbSaslStart": true, "copydbgetnonce": true, "copydb": true,
}
