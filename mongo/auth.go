// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"context"
	"crypto/hmac"
	"crypto/md5"
	"crypto/pbkdf2"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"slices"
	"strconv"
	"strings"

	"github.com/gsoultan/caduceus/internal/saslprep"
	"github.com/gsoultan/caduceus/mongo/bson"
)

// ErrAuth wraps a login that failed; it never quotes the password.
var ErrAuth = errors.New("mongo: authentication failed")

// maxSCRAMIterations bounds the key stretching a server may ask for, as the
// PostgreSQL driver's does: past it, a server, or anything in its place,
// could hold a login in PBKDF2 for minutes, deaf to its context. MongoDB's
// default is 15,000 for SHA-256 and 10,000 for SHA-1.
const maxSCRAMIterations = 1_000_000

// maxSCRAMRounds bounds the empty rounds after the server's proof, of which
// MongoDB sends at most one.
const maxSCRAMRounds = 4

func (c *conn) authenticate(ctx context.Context, hello bson.Raw) error {
	a := c.config.Auth
	mech := a.Mechanism
	if mech == "" {
		mech = "SCRAM-SHA-1"
		if slices.Contains(c.desc.saslMechs, "SCRAM-SHA-256") || c.desc.saslMechs == nil {
			mech = "SCRAM-SHA-256"
		}
	}
	var err error
	switch mech {
	case "SCRAM-SHA-256":
		err = c.scram(ctx, a, sha256.New, "SCRAM-SHA-256", saslprep.Prepare(a.Password))
	case "SCRAM-SHA-1":
		sum := md5.Sum([]byte(a.Username + ":mongo:" + a.Password))
		err = c.scram(ctx, a, sha1.New, "SCRAM-SHA-1", hex.EncodeToString(sum[:]))
	case "PLAIN":
		payload := []byte("\x00" + a.Username + "\x00" + a.Password)
		_, err = c.command(ctx, bson.D{
			{Key: "saslStart", Value: int32(1)}, {Key: "mechanism", Value: "PLAIN"},
			{Key: "payload", Value: bson.Binary{Data: payload}}, {Key: "autoAuthorize", Value: int32(1)},
			{Key: "$db", Value: a.Source},
		}, nil)
	case "MONGODB-X509":
		cmd := bson.D{{Key: "authenticate", Value: int32(1)}, {Key: "mechanism", Value: "MONGODB-X509"}}
		if a.Username != "" {
			cmd = append(cmd, bson.E{Key: "user", Value: a.Username})
		}
		_, err = c.command(ctx, append(cmd, bson.E{Key: "$db", Value: "$external"}), nil)
	default:
		return fmt.Errorf("%w: mechanism %s is not supported", ErrAuth, mech)
	}
	if err != nil {
		var ne *NetworkError
		if errors.As(err, &ne) {
			return err
		}
		return fmt.Errorf("%w: %s as %q on %q: %w", ErrAuth, mech, a.Username, a.Source, err)
	}
	return nil
}

// scram runs RFC 5802's exchange, with MongoDB's skipEmptyExchange.
func (c *conn) scram(ctx context.Context, a *Credential, h func() hash.Hash, mech, password string) error {
	nonceBytes := make([]byte, 24)
	_, _ = rand.Read(nonceBytes)
	clientNonce := base64.StdEncoding.EncodeToString(nonceBytes)
	user := strings.NewReplacer("=", "=3D", ",", "=2C").Replace(a.Username)
	first := "n=" + user + ",r=" + clientNonce
	r, err := c.command(ctx, bson.D{
		{Key: "saslStart", Value: int32(1)}, {Key: "mechanism", Value: mech},
		{Key: "payload", Value: bson.Binary{Data: []byte("n,," + first)}},
		{Key: "options", Value: bson.D{{Key: "skipEmptyExchange", Value: true}}},
		{Key: "$db", Value: a.Source},
	}, nil)
	if err != nil {
		return err
	}
	convID := r.Lookup("conversationId")
	_, serverFirst, _ := r.Lookup("payload").Binary()
	fields := scramFields(string(serverFirst))
	nonce, salt64, iterText := fields["r"], fields["s"], fields["i"]
	iterations, err := strconv.Atoi(iterText)
	if !strings.HasPrefix(nonce, clientNonce) || len(nonce) == len(clientNonce) || err != nil || iterations < 4096 || iterations > maxSCRAMIterations {
		return errors.New("the server's first SCRAM message is malformed or too weak")
	}
	salt, err := base64.StdEncoding.DecodeString(salt64)
	if err != nil {
		return errors.New("the server's salt is not base64")
	}
	size := h().Size()
	salted, err := pbkdf2.Key(h, password, salt, iterations, size)
	if err != nil {
		return err
	}
	mac := func(key []byte, msg string) []byte {
		m := hmac.New(h, key)
		m.Write([]byte(msg))
		return m.Sum(nil)
	}
	clientKey := mac(salted, "Client Key")
	hs := h()
	hs.Write(clientKey)
	storedKey := hs.Sum(nil)
	withoutProof := "c=biws,r=" + nonce
	authMessage := first + "," + string(serverFirst) + "," + withoutProof
	sig := mac(storedKey, authMessage)
	proof := make([]byte, len(clientKey))
	subtle.XORBytes(proof, clientKey, sig)
	final := withoutProof + ",p=" + base64.StdEncoding.EncodeToString(proof)
	r, err = c.command(ctx, bson.D{
		{Key: "saslContinue", Value: int32(1)}, {Key: "conversationId", Value: convID},
		{Key: "payload", Value: bson.Binary{Data: []byte(final)}}, {Key: "$db", Value: a.Source},
	}, nil)
	if err != nil {
		return err
	}
	_, serverFinal, _ := r.Lookup("payload").Binary()
	serverSig := mac(mac(salted, "Server Key"), authMessage)
	got, err := base64.StdEncoding.DecodeString(scramFields(string(serverFinal))["v"])
	if err != nil || !hmac.Equal(got, serverSig) {
		return errors.New("the server did not prove it knows the password")
	}
	for round := 0; ; round++ {
		if done, _ := r.Lookup("done").Bool(); done {
			break
		}
		if round == maxSCRAMRounds {
			return errors.New("the server never finished the SCRAM exchange")
		}
		r, err = c.command(ctx, bson.D{
			{Key: "saslContinue", Value: int32(1)}, {Key: "conversationId", Value: convID},
			{Key: "payload", Value: bson.Binary{Data: []byte{}}}, {Key: "$db", Value: a.Source},
		}, nil)
		if err != nil {
			return err
		}
	}
	return nil
}

func scramFields(s string) map[string]string {
	m := map[string]string{}
	for part := range strings.SplitSeq(s, ",") {
		if len(part) >= 2 && part[1] == '=' {
			m[part[:1]] = part[2:]
		}
	}
	return m
}
