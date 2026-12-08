// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import "testing"

// TestPickWraps picks nodes once the turn count passes 1<<31, which as an
// int on a 32-bit platform is negative and indexed before the first node.
func TestPickWraps(t *testing.T) {
	c, err := NewClient(Config{Addresses: []string{"http://a:9200", "http://b:9200", "http://c:9200"}})
	if err != nil {
		t.Fatal(err)
	}
	c.next.Store(1<<32 - 2)
	for range 4 {
		if got := len(c.pick()); got != 3 {
			t.Fatalf("picked %d nodes, want 3", got)
		}
	}
}
