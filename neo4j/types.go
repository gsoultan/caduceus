// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"fmt"
	"time"
)

// Node is a node of the graph. ID is its legacy numeric id; ElementID, from
// Neo4j 5 and Bolt 5, is the id to match it by, as elementId(n).
type Node struct {
	ID        int64
	ElementID string
	Labels    []string
	Props     map[string]any
}

// Relationship is a relationship of the graph, from the node StartID to the
// node EndID. In a Path, an unbound relationship is given the start and end
// it has there.
type Relationship struct {
	ID             int64
	ElementID      string
	StartID        int64
	StartElementID string
	EndID          int64
	EndElementID   string
	Type           string
	Props          map[string]any
}

// Path is a walk through the graph: Nodes[0], Relationships[0], Nodes[1], and
// so on, one more node than relationships.
type Path struct {
	Nodes         []Node
	Relationships []Relationship
}

// Date is a Cypher DATE: a calendar day with no time or zone. Its Time is
// midnight UTC of that day.
type Date struct{ time.Time }

// NewDate makes a Date.
func NewDate(year int, month time.Month, day int) Date {
	return Date{time.Date(year, month, day, 0, 0, 0, 0, time.UTC)}
}

func (d Date) days() int64 {
	y, m, day := d.Date()
	return time.Date(y, m, day, 0, 0, 0, 0, time.UTC).Unix() / 86400
}

func dateFromDays(days int64) Date {
	return Date{time.Unix(days*86400, 0).UTC()}
}

// String is the date as Cypher prints it, 2024-02-29.
func (d Date) String() string { return d.Format(time.DateOnly) }

// LocalTime is a Cypher LOCAL TIME: the time since midnight, with no zone.
type LocalTime time.Duration

// NewLocalTime makes a LocalTime.
func NewLocalTime(hour, minute, second, nanosecond int) LocalTime {
	return LocalTime(time.Duration(hour)*time.Hour + time.Duration(minute)*time.Minute + time.Duration(second)*time.Second + time.Duration(nanosecond))
}

// String is the time as Cypher prints it, 13:45:30.5.
func (t LocalTime) String() string {
	d := time.Duration(t)
	s := fmt.Sprintf("%02d:%02d:%02d", d/time.Hour, d%time.Hour/time.Minute, d%time.Minute/time.Second)
	if ns := d % time.Second; ns != 0 {
		frac := fmt.Sprintf("%09d", ns)
		for frac[len(frac)-1] == '0' {
			frac = frac[:len(frac)-1]
		}
		s += "." + frac
	}
	return s
}

// OffsetTime is a Cypher ZONED TIME: a time of day at an offset from UTC.
type OffsetTime struct {
	Time   LocalTime
	Offset time.Duration
}

// LocalDateTime is a Cypher LOCAL DATETIME: a date and time with no zone.
// Its Time carries the wall clock in UTC.
type LocalDateTime struct{ time.Time }

// NewLocalDateTime makes a LocalDateTime from a time's wall clock, whatever
// its zone.
func NewLocalDateTime(t time.Time) LocalDateTime {
	return LocalDateTime{time.Date(t.Year(), t.Month(), t.Day(), t.Hour(), t.Minute(), t.Second(), t.Nanosecond(), time.UTC)}
}

// Duration is a Cypher DURATION, which unlike a time.Duration keeps months
// and days apart from seconds, as a month is not a fixed length. A
// time.Duration sent as a parameter becomes one of seconds alone.
type Duration struct {
	Months  int64
	Days    int64
	Seconds int64
	Nanos   int32
}

// Point2D is a Cypher POINT in two dimensions: SRID 7203 is cartesian, 4326
// WGS-84, where X is the longitude and Y the latitude.
type Point2D struct {
	SRID uint32
	X, Y float64
}

// Point3D is a Cypher POINT in three dimensions: SRID 9157 is cartesian, 4979
// WGS-84.
type Point3D struct {
	SRID    uint32
	X, Y, Z float64
}

// UnknownZoneDateTime is a ZONED DATETIME whose zone the program's time
// zone database does not have, so that it cannot be a time.Time. Importing
// time/tzdata gives the program every zone. Seconds and Nanos are since the
// epoch in UTC, or, if Local is set, of the wall clock in that zone.
type UnknownZoneDateTime struct {
	Seconds int64
	Nanos   int64
	Zone    string
	Local   bool
}
