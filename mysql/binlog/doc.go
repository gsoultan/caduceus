// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package binlog decodes MySQL and MariaDB binary log events: what a server
// sends a replica, and so what change data capture reads.
//
// It holds no connection. Start a stream with mysql.Conn.StartBinlogDump, hand
// each event mysql.Conn.ReadBinlogEvent returns to a Decoder, in order, and act
// on the events it returns:
//
//	err := conn.StartBinlogDump(ctx, mysql.BinlogDumpOptions{ServerID: 1001, File: file, Position: pos})
//	d := binlog.NewDecoder()
//	for {
//		raw, err := conn.ReadBinlogEvent(ctx)
//		if err != nil {
//			return err
//		}
//		event, err := d.Decode(raw)
//		if err != nil {
//			return err
//		}
//		switch e := event.(type) {
//		case *binlog.RowsEvent:
//			for _, row := range e.Rows {
//				handle(e.Op, e.Table, row.Before, row.After)
//			}
//		case *binlog.XIDEvent:
//			save(d.Position(), d.GTIDSet())
//		}
//	}
//
// Rows are only logged as rows when binlog_format is ROW, the default since
// MySQL 5.7.7 and MariaDB 10.2.4; a statement logged as text arrives as a
// QueryEvent. Column names, enum and set labels, and primary keys are in the
// stream only when binlog_row_metadata is FULL (MySQL 8.0.1 and later, MariaDB
// 10.5 and later); otherwise a Table knows its columns by position alone.
//
// Decoder.Position and Decoder.GTIDSet move only at the end of a transaction,
// at its XID or COMMIT, so either is a point a new stream can start from
// without replaying half a transaction or skipping the rest of one.
package binlog
