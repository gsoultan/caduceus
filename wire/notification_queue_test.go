// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"encoding/binary"
	"strconv"
	"testing"
)

func notificationBody(pid uint32, channel, payload string) []byte {
	body := binary.BigEndian.AppendUint32(nil, pid)
	body = append(append(body, channel...), 0)
	return append(append(body, payload...), 0)
}

// A connection that LISTENs and is never waited on used to keep every
// notification it was sent, until the process ran out of memory.
func TestNotificationQueueIsBounded(t *testing.T) {
	conn := standIn(nil, &Config{MaxQueuedNotifications: 3})
	for i := range 10 {
		conn.notified(notificationBody(uint32(i), "jobs", strconv.Itoa(i)))
	}
	pending := conn.Notifications()
	if len(pending) != 3 {
		t.Fatalf("queued %d notifications, want 3", len(pending))
	}
	for i, note := range pending {
		if want := strconv.Itoa(7 + i); note.Payload != want {
			t.Fatalf("notification %d is %q, want %q: the newest are kept", i, note.Payload, want)
		}
	}
	if got := conn.DroppedNotifications(); got != 7 {
		t.Fatalf("DroppedNotifications() = %d, want 7", got)
	}
}

func TestNotificationQueueDefaultsAndUnbounded(t *testing.T) {
	conn := standIn(nil, &Config{})
	for i := range DefaultMaxQueuedNotifications + 5 {
		conn.notified(notificationBody(uint32(i), "c", ""))
	}
	if got := len(conn.Notifications()); got != DefaultMaxQueuedNotifications {
		t.Fatalf("queued %d with the default, want %d", got, DefaultMaxQueuedNotifications)
	}

	conn = standIn(nil, &Config{MaxQueuedNotifications: -1})
	for i := range DefaultMaxQueuedNotifications + 5 {
		conn.notified(notificationBody(uint32(i), "c", ""))
	}
	if got := len(conn.Notifications()); got != DefaultMaxQueuedNotifications+5 {
		t.Fatalf("queued %d with no bound, want all %d", got, DefaultMaxQueuedNotifications+5)
	}
}
