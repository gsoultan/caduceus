// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"bytes"
	"encoding/binary"
	"errors"
	"runtime"
	"testing"

	"github.com/gsoultan/caduceus/mongo/bson"
)

func TestMessageRoundTrip(t *testing.T) {
	body, _ := bson.Marshal(bson.D{{Key: "insert", Value: "c"}, {Key: "$db", Value: "d"}})
	doc, _ := bson.Marshal(bson.D{{Key: "_id", Value: 1}})
	msg := appendMsg(nil, 7, 0, body, []sequence{{identifier: "documents", docs: [][]byte{doc, doc}}})
	for _, compress := range []bool{false, true} {
		m := msg
		if compress {
			var err error
			if m, err = compressMsg(msg, -1); err != nil {
				t.Fatal(err)
			}
		}
		read, err := readMessage(bytes.NewReader(m), nil, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		rep, err := parseReply(read, 1<<20)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(rep.body, body) || len(rep.seqs) != 1 || rep.seqs[0].identifier != "documents" || len(rep.seqs[0].docs) != 2 {
			t.Fatalf("compress=%v: %+v", compress, rep)
		}
	}
	if commandName(body) != "insert" {
		t.Fatalf("commandName = %q", commandName(body))
	}
}

func TestReadMessageLimits(t *testing.T) {
	big := []byte{0, 0, 0, 0x7f}
	if _, err := readMessage(bytes.NewReader(big), nil, 1<<20); !errors.Is(err, ErrProtocol) {
		t.Fatalf("oversized message: %v", err)
	}
}

func TestCommandErrorClassification(t *testing.T) {
	r, _ := bson.Marshal(bson.D{{Key: "ok", Value: 0.0}, {Key: "code", Value: int32(10107)}, {Key: "codeName", Value: "NotWritablePrimary"}, {Key: "errmsg", Value: "not primary"}, {Key: "errorLabels", Value: bson.A{"RetryableWriteError"}}})
	err := commandError(r)
	if !isNotPrimary(err) || !HasErrorLabel(err, LabelRetryableWrite) || !isRetryable(err, true) || !isRetryable(err, false) {
		t.Fatalf("classification of %v", err)
	}
	r, _ = bson.Marshal(bson.D{{Key: "ok", Value: 1.0}, {Key: "n", Value: int32(0)}, {Key: "writeErrors", Value: bson.A{bson.D{{Key: "index", Value: int32(0)}, {Key: "code", Value: int32(11000)}, {Key: "errmsg", Value: "E11000 duplicate key"}}}}})
	if err := commandError(r); !IsDuplicateKeyError(err) {
		t.Fatalf("duplicate key: %v", err)
	}
}

func FuzzReadReply(f *testing.F) {
	body, _ := bson.Marshal(bson.D{{Key: "ok", Value: 1.0}})
	f.Add(appendMsg(nil, 1, 0, body, []sequence{{identifier: "x", docs: [][]byte{body}}}))
	c, _ := compressMsg(appendMsg(nil, 1, 0, body, nil), -1)
	f.Add(c)
	f.Fuzz(func(t *testing.T, b []byte) {
		msg, err := readMessage(bytes.NewReader(b), nil, 1<<16)
		if err != nil {
			return
		}
		rep, err := parseReply(msg, 1<<16)
		if err != nil {
			return
		}
		_ = commandError(rep.body)
		_ = parseDescription("h:1", rep.body, 0)
	})
}

// TestCompressedSizeClaim reads an OP_COMPRESSED message of a few bytes
// that claims to inflate to the largest message allowed. Deflate cannot
// grow that much, so it is refused before the claim is allocated.
func TestCompressedSizeClaim(t *testing.T) {
	const max = 48 << 20
	msg := make([]byte, headerLen, headerLen+9+16)
	binary.LittleEndian.PutUint32(msg[12:], uint32(opCompressed))
	msg = binary.LittleEndian.AppendUint32(msg, uint32(opMsg))
	msg = binary.LittleEndian.AppendUint32(msg, max)
	msg = append(msg, compressorZlib)
	msg = append(msg, 0x78, 0x9c, 1, 2, 3, 4, 5, 6, 7, 8, 9, 10, 11, 12, 13, 14)
	binary.LittleEndian.PutUint32(msg, uint32(len(msg)))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := parseReply(msg, max)
	runtime.ReadMemStats(&after)
	if !errors.Is(err, ErrProtocol) {
		t.Fatalf("parseReply = %v", err)
	}
	if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
		t.Fatalf("a %d-byte message allocated %d bytes", len(msg), n)
	}
}
