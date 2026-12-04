// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package cdc is the shape every caduceus change data capture source shares:
// PostgreSQL's logical replication, MongoDB's change streams, and the
// sources for the other databases as they come.
//
// Each database keeps its own native reader, fast and exact for that
// database: package replication's Decoder.DecodeEvent allocates nothing, and
// package mongo's ChangeStream hands over the server's own documents. A
// Source is what a program that copies changes from more than one database
// reads instead: one Change at a time, its rows as maps, and a Position that
// the same source takes back to resume after it.
//
//	for {
//		ch, err := src.Next(ctx)
//		if err != nil {
//			return err
//		}
//		if err := apply(ch); err != nil {
//			return err
//		}
//		if ch.Position != "" {
//			save(ch.Position) // resume here after a restart
//		}
//	}
//
// A Position is text, so it can be stored anywhere: a PostgreSQL LSN, a MySQL
// binlog file and offset or GTID set, a MongoDB resume token, a SQL Server
// LSN, an Oracle SCN. Only the source that gave it can read it back.
//
// A source whose server keeps the reader's progress, as a PostgreSQL slot
// does, is also an Acker: Ack tells the server it may let go of everything up
// to a Position. A source that keeps nothing on the server is not, and the
// program's saved Position is all there is.
package cdc
