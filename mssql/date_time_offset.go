// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "time"

// DateTimeOffset is an argument sent as datetimeoffset(7): the instant with
// its own UTC offset, where a time.Time is sent as datetime2(7), wall time in
// Config.Location.
//
// go-mssqldb sends every time.Time this way, so a program moving from it can
// wrap its time.Time arguments to keep what it stored: the server converts a
// datetimeoffset to datetime, datetime2, date or time by keeping the wall time
// at the value's own offset, and to a string with the offset written out.
type DateTimeOffset time.Time

// appendDateTimeOffset appends t as a datetimeoffset(7) value: the UTC time
// of day and date, as datetime2 writes them, then the offset in minutes.
func appendDateTimeOffset(b []byte, t time.Time) []byte {
	b = appendDateTime2(b, t, time.UTC)
	_, offset := t.Zone()
	minutes := int16(offset / 60)
	return append(b, byte(minutes), byte(uint16(minutes)>>8))
}
