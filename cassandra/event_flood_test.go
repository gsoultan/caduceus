// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"net"
	"runtime"
	"testing"
	"time"
)

// TestEventFlood has a node push a burst of topology and schema events.
// Each asks for a reload; one waiting reload covers the rest, where before
// every event held a goroutine of its own.
func TestEventFlood(t *testing.T) {
	s := &Session{config: &Config{ConnectTimeout: time.Second}, stop: make(chan struct{})}
	var topo, schema writer
	topo.string("TOPOLOGY_CHANGE")
	topo.string("NEW_NODE")
	topo.byte(4)
	topo.b = append(topo.b, net.IPv4(10, 0, 0, 1).To4()...)
	topo.int(9042)
	schema.string("SCHEMA_CHANGE")
	schema.string("UPDATED")
	schema.string("KEYSPACE")
	schema.string("ks")

	before := runtime.NumGoroutine()
	for range 1000 {
		s.event(frame{opcode: opEvent, body: topo.b})
		s.event(frame{opcode: opEvent, body: schema.b})
	}
	if n := runtime.NumGoroutine() - before; n > 10 {
		t.Fatalf("2000 events hold %d goroutines", n)
	}
}
