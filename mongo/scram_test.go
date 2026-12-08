// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"bufio"
	"context"
	"crypto/sha256"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// TestSCRAMIterationBound has a server ask for 2^31-1 PBKDF2 iterations,
// minutes of work that no context could interrupt. The login refuses it.
func TestSCRAMIterationBound(t *testing.T) {
	client, server := net.Pipe()
	defer client.Close()
	defer server.Close()
	go func() {
		br := bufio.NewReader(server)
		msg, err := readMessage(br, nil, 1<<20)
		if err != nil {
			return
		}
		req, err := parseReply(msg, 1<<20)
		if err != nil {
			return
		}
		_, first, _ := bson.Raw(req.body).Lookup("payload").Binary()
		nonce := strings.SplitN(string(first), "r=", 2)[1]
		payload := "r=" + nonce + "srv,s=c2FsdA==,i=2147483647"
		body, _ := bson.Marshal(bson.D{{Key: "ok", Value: 1.0}, {Key: "conversationId", Value: int32(1)},
			{Key: "done", Value: false}, {Key: "payload", Value: bson.Binary{Data: []byte(payload)}}})
		out := appendMsg(nil, 1, 0, body, nil)
		copy(out[8:12], msg[4:8]) // responseTo: the request's ID
		_, _ = server.Write(out)
	}()
	c := &conn{netConn: client, reader: bufio.NewReader(client), address: "pipe", config: &Config{}}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- c.scram(ctx, &Credential{Username: "u", Password: "p", Source: "admin"}, sha256.New, "SCRAM-SHA-256", "p")
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "too weak") {
			t.Fatalf("the login went on: %v", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the login is still stretching the key")
	}
}
