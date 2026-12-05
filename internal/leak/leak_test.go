// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package leak

import (
	"testing"
	"time"
)

func TestNilTrackerDoesNothing(t *testing.T) {
	var tracker *Tracker = New(0, nil)
	if tracker != nil {
		t.Fatal("New(0) made a Tracker")
	}
	tracker.Take(1)
	tracker.Give(1)
	tracker.Close()
}

func TestGivenBackIsNotReported(t *testing.T) {
	tracker := New(time.Hour, func(Report) { t.Error("reported") })
	defer tracker.Close()
	tracker.Take(1)
	tracker.Give(1)
	if found := tracker.overdue(time.Now().Add(2 * time.Hour)); len(found) != 0 {
		t.Fatalf("overdue = %v, want none", found)
	}
	tracker.Take(2)
	if found := tracker.overdue(time.Now().Add(2 * time.Hour)); len(found) != 1 {
		t.Fatalf("overdue = %v, want the one held", found)
	}
	if found := tracker.overdue(time.Now().Add(3 * time.Hour)); len(found) != 0 {
		t.Fatalf("a hold was reported twice: %v", found)
	}
}
