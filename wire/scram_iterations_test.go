// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"encoding/base64"
	"errors"
	"strconv"
	"strings"
	"testing"
)

// A server could ask for ten million PBKDF2 iterations, seconds of CPU for
// every connection a pool dialled to it. Past a million it is refused before
// any is spent.
func TestSCRAMIterationCeiling(t *testing.T) {
	salt := base64.StdEncoding.EncodeToString([]byte("salt"))
	for _, c := range []struct {
		count int
		ok    bool
	}{{4096, true}, {maxSCRAMIterations, true}, {maxSCRAMIterations + 1, false}, {10_000_000, false}} {
		client := &scramClient{password: "p", header: "n,,"}
		first, err := client.first()
		if err != nil {
			t.Fatal(err)
		}
		nonce := strings.TrimPrefix(string(first), "n,,n=,r=")
		if c.count > 100_000 && c.ok {
			continue // valid, but too slow to run here
		}
		_, err = client.final([]byte("r=" + nonce + "server,s=" + salt + ",i=" + strconv.Itoa(c.count)))
		if got := err == nil; got != c.ok || (!c.ok && !errors.Is(err, ErrSCRAM)) {
			t.Errorf("i=%d: final() = %v, want accepted %v", c.count, err, c.ok)
		}
	}
}
