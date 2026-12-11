// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package leakcheck fails a package's tests when a goroutine the module
// started, or an HTTP connection it opened, outlives them. Only tests import
// it: a package's TestMain calls Main.
package leakcheck

import (
	"fmt"
	"os"
	"runtime"
	"runtime/pprof"
	"strings"
	"testing"
	"time"
)

// grace is how long stray goroutines are given to end once the tests have:
// a connection's reader notices its socket closed, a timer fires.
const grace = 5 * time.Second

// Main runs the tests, then fails the run if any goroutine of the module is
// still alive grace later, or if the runtime finds one blocked for good on
// something nothing else can reach.
func Main(m *testing.M) {
	code := m.Run()
	if code == 0 {
		if leaked := Leaked(grace); leaked != "" {
			fmt.Fprintf(os.Stderr, "goroutines leaked after the tests:\n\n%s\n", leaked)
			code = 1
		}
	}
	os.Exit(code)
}

// Leaked waits up to grace for stray goroutines to end and returns the stacks
// of those that do not, or "" when none is left.
func Leaked(grace time.Duration) string {
	deadline := time.Now().Add(grace)
	for {
		leaked := stray()
		if leaked == "" {
			leaked = blockedForever()
		}
		if leaked == "" {
			return ""
		}
		if time.Now().After(deadline) {
			return leaked
		}
		time.Sleep(20 * time.Millisecond)
	}
}

// stray is the stacks of the goroutines, other than this one, that run the
// module's code or hold an idle HTTP connection.
func stray() string {
	buf := make([]byte, 1<<20)
	for {
		n := runtime.Stack(buf, true)
		if n < len(buf) {
			buf = buf[:n]
			break
		}
		buf = make([]byte, 2*len(buf))
	}
	var leaked []string
	for i, g := range strings.Split(string(buf), "\n\n") {
		if i == 0 { // this goroutine
			continue
		}
		if ours(g) || strings.Contains(g, "net/http.(*persistConn)") {
			leaked = append(leaked, g)
		}
	}
	return strings.Join(leaked, "\n\n")
}

// ours reports whether a goroutine's stack runs the module's code, leaving
// out this package and the test binary's own frames.
func ours(stack string) bool {
	for line := range strings.SplitSeq(stack, "\n") {
		if (strings.Contains(line, "github.com/gsoultan/caduceus/") || strings.Contains(line, "github.com/gsoultan/caduceus.")) &&
			!strings.Contains(line, "/internal/leakcheck.") {
			return true
		}
	}
	return false
}

// blockedForever asks the runtime, through the goroutineleak profile, for
// the goroutines of the module blocked on a channel, lock or condition that
// no running goroutine can reach any more: leaked whatever the grace.
func blockedForever() string {
	p := pprof.Lookup("goroutineleak")
	if p == nil {
		return ""
	}
	var b strings.Builder
	if err := p.WriteTo(&b, 2); err != nil {
		return ""
	}
	var leaked []string
	for g := range strings.SplitSeq(b.String(), "\n\n") {
		// The profile lists every goroutine at debug 2, this one first;
		// those it found leaked are marked so.
		if strings.HasPrefix(g, "goroutine ") && strings.Contains(firstLine(g), "(leaked)") && ours(g) {
			leaked = append(leaked, g)
		}
	}
	return strings.Join(leaked, "\n\n")
}

func firstLine(s string) string {
	line, _, _ := strings.Cut(s, "\n")
	return line
}
