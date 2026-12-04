// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"sync"
)

// maxConcurrentKills is how many KILL QUERY connections are open at once to
// one server. A cancel past it waits for one of them to finish, within
// killTimeout, and is given up if none does: the statement then runs to its
// end, as it would against a server that refused the connection.
const maxConcurrentKills = 4

// killSlots limits the KILL QUERY connections open to each server.
var killSlots = &killLimiter{slots: map[string]chan struct{}{}}

type killLimiter struct {
	mu    sync.Mutex
	slots map[string]chan struct{}
}

// acquire takes one of server's slots, waiting until ctx ends. It reports
// whether it got one; release gives it back.
func (l *killLimiter) acquire(ctx context.Context, server string) (release func(), ok bool) {
	l.mu.Lock()
	slots := l.slots[server]
	if slots == nil {
		slots = make(chan struct{}, maxConcurrentKills)
		l.slots[server] = slots
	}
	l.mu.Unlock()
	select {
	case slots <- struct{}{}:
		return func() { <-slots }, true
	case <-ctx.Done():
		return nil, false
	}
}
