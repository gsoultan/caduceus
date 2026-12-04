// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"bytes"
	"crypto/aes"
	"crypto/cipher"
	"crypto/hmac"
	"crypto/md5"
	"crypto/rand"
	"crypto/sha1"
	"crypto/sha512"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// Verifier types: 11g's SHA-1 and 12c's PBKDF2 with SHA-512. The 10g DES
// verifier is refused: a server that still keeps one also keeps a newer one
// unless it is set to allow nothing else.
const (
	verifier11g = 6949
	verifier12c = 18453
)

// logon modes.
const (
	modeUserAndPass = 0x100
	modeNoNewPass   = 0x1
	modeSysDBA      = 0x20
	modeSysOper     = 0x40
)

// authenticate runs O5LOGON: the first call names the user and gets the
// server's encrypted session key and the verifier's salt; the second sends
// the client's session key and the password encrypted under both.
func (c *Conn) authenticate(user, password string, mode uint32) error {
	t := c.t
	host, _ := os.Hostname()
	osUser := os.Getenv("USER")
	pid := strconv.Itoa(os.Getpid())

	t.begin()
	t.putBytes(3, 0x76, 0, 1)
	t.putUB(uint64(len(user)))
	t.putUB(uint64(mode | modeNoNewPass))
	t.putBytes(1, 1, 5, 1, 1)
	t.putCLR([]byte(user))
	t.putKeyVal("AUTH_TERMINAL", host, 0)
	t.putKeyVal("AUTH_PROGRAM_NM", "caduceus", 0)
	t.putKeyVal("AUTH_MACHINE", host, 0)
	t.putKeyVal("AUTH_PID", pid, 0)
	t.putKeyVal("AUTH_SID", osUser, 0)
	if err := t.send(); err != nil {
		return err
	}

	params := map[string]string{}
	var vfrType int
	err := c.readReply(func(msg byte) (bool, error) {
		if msg != 8 {
			return false, nil
		}
		n, err := t.int()
		if err != nil {
			return true, err
		}
		for range n {
			k, v, num, err := t.keyVal()
			if err != nil {
				return true, err
			}
			key := strings.TrimSpace(string(k))
			if _, seen := params[key]; !seen {
				params[key] = string(v)
				if key == "AUTH_VFR_DATA" {
					vfrType = num
				}
			}
		}
		return true, nil
	})
	if err != nil {
		return err
	}
	compat := c.nego.compileCaps[4]
	eServerKey := params["AUTH_SESSKEY"]
	if len(eServerKey) != 64 && len(eServerKey) != 96 {
		return errors.New("oracle: logon: the server sent no session key")
	}
	salt, err := hex.DecodeString(params["AUTH_VFR_DATA"])
	if err != nil {
		return errors.New("oracle: logon: invalid verifier salt")
	}
	var key, speedy []byte
	padding := false
	switch vfrType {
	case verifier11g:
		if compat&2 == 0 {
			padding = true
		}
		h := sha1.Sum(append([]byte(password), salt...))
		key = append(h[:], 0, 0, 0, 0)
	case verifier12c:
		count, _ := strconv.Atoi(params["AUTH_PBKDF2_VGEN_COUNT"])
		if count < 4096 || count > 100000000 {
			count = 4096
		}
		speedy = pbkdf2SHA512([]byte(password), append(append([]byte(nil), salt...), "AUTH_PBKDF2_SPEEDY_KEY"...), count)
		h := sha512.Sum512(append(append([]byte(nil), speedy...), salt...))
		key = h[:32]
	default:
		return fmt.Errorf("oracle: logon: unsupported password verifier %d (the 10g verifier is not supported)", vfrType)
	}
	serverKey, err := aesCBCDecrypt(key, eServerKey, padding)
	if err != nil {
		return err
	}
	clientKey := make([]byte, len(serverKey))
	for {
		_, _ = rand.Read(clientKey)
		if !bytes.Equal(clientKey, serverKey) {
			break
		}
	}
	eClientKey, err := aesCBCEncrypt(key, clientKey, padding)
	if err != nil {
		return err
	}
	var passKey []byte
	if compat&32 != 0 {
		var buf []byte
		var n int
		switch vfrType {
		case verifier11g:
			buf, n = append(append([]byte(nil), clientKey[:24]...), serverKey[:24]...), 24
		case verifier12c:
			buf, n = append(append([]byte(nil), clientKey...), serverKey...), 32
		}
		cskSalt, err := hex.DecodeString(params["AUTH_PBKDF2_CSK_SALT"])
		if err != nil || len(cskSalt) != 16 {
			return errors.New("oracle: logon: invalid AUTH_PBKDF2_CSK_SALT")
		}
		sder, _ := strconv.Atoi(params["AUTH_PBKDF2_SDER_COUNT"])
		if sder < 3 || sder > 100000000 {
			sder = 3
		}
		passKey = pbkdf2SHA512([]byte(strings.ToUpper(hex.EncodeToString(buf))), cskSalt, sder)[:n]
	} else {
		if vfrType != verifier11g {
			return errors.New("oracle: logon: unsupported key derivation")
		}
		x := make([]byte, 24)
		for i := range x {
			x[i] = serverKey[16+i] ^ clientKey[16+i]
		}
		a := md5.Sum(x[:16])
		b := md5.Sum(x[16:])
		passKey = append(a[:], b[:]...)[:24]
	}
	prefix := make([]byte, 16)
	_, _ = rand.Read(prefix)
	ePassword, err := aesCBCEncrypt(passKey, append(prefix, password...), true)
	if err != nil {
		return err
	}
	var eSpeedy string
	if vfrType == verifier12c {
		_, _ = rand.Read(prefix)
		if eSpeedy, err = aesCBCEncrypt(passKey, append(append([]byte(nil), prefix...), speedy...), false); err != nil {
			return err
		}
	}

	type kv struct {
		k, v string
		f    uint32
	}
	pairs := []kv{{"AUTH_SESSKEY", eClientKey, 1}, {"AUTH_PASSWORD", ePassword, 0}}
	if eSpeedy != "" {
		pairs = append(pairs, kv{"AUTH_PBKDF2_SPEEDY_KEY", eSpeedy, 0})
	}
	pairs = append(pairs,
		kv{"AUTH_TERMINAL", host, 0},
		kv{"AUTH_PROGRAM_NM", "caduceus", 0},
		kv{"AUTH_MACHINE", host, 0},
		kv{"AUTH_PID", pid, 0},
		kv{"AUTH_SID", osUser, 0},
		kv{"AUTH_CONNECT_STRING", c.descriptor, 0},
		kv{"SESSION_CLIENT_CHARSET", strconv.Itoa(c.nego.charset), 0},
		kv{"SESSION_CLIENT_LIB_TYPE", "0", 0},
		kv{"SESSION_CLIENT_DRIVER_NAME", "caduceus", 0},
		kv{"SESSION_CLIENT_VERSION", "1.0.0.0", 0},
		kv{"SESSION_CLIENT_LOBATTR", "1", 0},
		kv{"AUTH_ALTER_SESSION", "ALTER SESSION SET TIME_ZONE='+00:00'\x00", 1},
	)
	t.begin()
	t.putBytes(3, 0x73, 0, 1)
	t.putUB(uint64(len(user)))
	t.putUB(uint64(mode | modeNoNewPass | modeUserAndPass))
	t.putBytes(1)
	t.putUB(uint64(len(pairs)))
	t.putBytes(1, 1)
	t.putCLR([]byte(user))
	for _, p := range pairs {
		t.putKeyVal(p.k, p.v, p.f)
	}
	if err := t.send(); err != nil {
		return err
	}
	c.session = map[string]string{}
	return c.readReply(func(msg byte) (bool, error) {
		if msg != 8 {
			return false, nil
		}
		n, err := t.int()
		if err != nil {
			return true, err
		}
		for range n {
			k, v, _, err := t.keyVal()
			if err != nil {
				return true, err
			}
			c.session[strings.TrimSpace(string(k))] = string(v)
		}
		return true, nil
	})
}

// pbkdf2SHA512 is PBKDF2 with HMAC-SHA-512, one block.
func pbkdf2SHA512(password, salt []byte, iterations int) []byte {
	mac := hmac.New(sha512.New, password)
	mac.Write(salt)
	mac.Write([]byte{0, 0, 0, 1})
	u := mac.Sum(nil)
	out := append([]byte(nil), u...)
	for i := 2; i <= iterations; i++ {
		mac.Reset()
		mac.Write(u)
		u = mac.Sum(u[:0])
		for j := range out {
			out[j] ^= u[j]
		}
	}
	return out
}

// aesCBCDecrypt decrypts hex text with a zero IV; with padding, PKCS#5
// padding is removed if present.
func aesCBCDecrypt(key []byte, text string, padding bool) ([]byte, error) {
	data, err := hex.DecodeString(text)
	if err != nil || len(data)%aes.BlockSize != 0 {
		return nil, errors.New("oracle: logon: invalid encrypted session key")
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	out := make([]byte, len(data))
	cipher.NewCBCDecrypter(block, make([]byte, aes.BlockSize)).CryptBlocks(out, data)
	if padding && len(out) > 0 {
		n := int(out[len(out)-1])
		if n > 0 && n < aes.BlockSize && bytes.Equal(out[len(out)-n:], bytes.Repeat([]byte{byte(n)}, n)) {
			out = out[:len(out)-n]
		}
	}
	return out, nil
}

// aesCBCEncrypt encrypts with a zero IV after PKCS#5 padding, returning
// upper-case hex; without padding the ciphertext is cut to the input's
// length.
func aesCBCEncrypt(key, data []byte, padding bool) (string, error) {
	block, err := aes.NewCipher(key)
	if err != nil {
		return "", err
	}
	n := aes.BlockSize - len(data)%aes.BlockSize
	padded := append(append([]byte(nil), data...), bytes.Repeat([]byte{byte(n)}, n)...)
	out := make([]byte, len(padded))
	cipher.NewCBCEncrypter(block, make([]byte, aes.BlockSize)).CryptBlocks(out, padded)
	if !padding {
		out = out[:len(data)]
	}
	return strings.ToUpper(hex.EncodeToString(out)), nil
}
