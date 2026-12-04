// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/mysql/binlog"
)

// binlogStart skips a server without a binary log, and returns where it is.
func binlogStart(t *testing.T, c *Conn) binlog.Position {
	t.Helper()
	ctx := t.Context()
	var on int
	if err := c.QueryRow(ctx, "SELECT @@log_bin").Scan(&on); err != nil {
		t.Fatal(err)
	}
	if on == 0 {
		t.Skip("the server has no binary log: start it with --log-bin")
	}
	var format string
	if err := c.QueryRow(ctx, "SELECT @@binlog_format").Scan(&format); err != nil {
		t.Fatal(err)
	}
	if format != "ROW" {
		t.Skip("binlog_format is " + format + ", not ROW")
	}
	for _, q := range []string{"SHOW BINARY LOG STATUS", "SHOW MASTER STATUS"} {
		rows, err := c.Query(ctx, q)
		if err != nil {
			continue
		}
		var p binlog.Position
		for rows.Next() {
			values, err := rows.Values()
			if err != nil {
				t.Fatal(err)
			}
			p.File = fmt.Sprint(values[0])
			_, _ = fmt.Sscan(fmt.Sprint(values[1]), &p.Pos)
		}
		if err := rows.Err(); err != nil {
			t.Fatal(err)
		}
		return p
	}
	t.Fatal("no binary log status")
	return binlog.Position{}
}

// readStream reads a non-blocking stream to its end.
func readStream(t *testing.T, o BinlogDumpOptions, seed *binlog.GTIDSet) ([]binlog.Event, *binlog.Decoder) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	c := connect(t)
	if err := c.StartBinlogDump(ctx, o); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Exec(ctx, "SELECT 1"); !errors.Is(err, ErrConnBusy) {
		t.Fatalf("a statement during a stream: %v, want ErrConnBusy", err)
	}
	d := binlog.NewDecoder()
	if seed != nil {
		d.SetGTIDSet(seed)
	}
	var events []binlog.Event
	for {
		raw, err := c.ReadBinlogEvent(ctx)
		if err == io.EOF {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		e, err := d.Decode(raw)
		if err != nil {
			t.Fatalf("decoding %v: %v", binlog.EventType(raw[4]), err)
		}
		events = append(events, e)
	}
	// The server ends the session with the stream.
	if !c.IsClosed() {
		t.Fatal("the connection is open after the end of the stream")
	}
	return events, d
}

func TestLiveBinlogRows(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	if _, err := c.Exec(ctx, "SET GLOBAL binlog_row_metadata = FULL"); err != nil {
		t.Skip("cannot set binlog_row_metadata: ", err)
	}
	t.Cleanup(func() { _, _ = c.Exec(context.Background(), "SET GLOBAL binlog_row_metadata = MINIMAL") })
	// A new connection sees the new global.
	c = connect(t)
	jsonType := "JSON"
	if c.MariaDB() {
		jsonType = "LONGTEXT"
	}
	mustExec(t, c, "DROP TABLE IF EXISTS binlog_types")
	mustExec(t, c, `CREATE TABLE binlog_types (
		id INT PRIMARY KEY,
		ti TINYINT, su SMALLINT UNSIGNED, mi MEDIUMINT, bu BIGINT UNSIGNED,
		f FLOAT, d DOUBLE, dec1 DECIMAL(20,6), dec2 DECIMAL(5,0),
		y YEAR, dt DATE, tm TIME(3), dtm DATETIME(6), ts TIMESTAMP(2) NULL,
		vc VARCHAR(300), ch CHAR(4), tx TEXT, bl BLOB, bn VARBINARY(8),
		en ENUM('red','green','blue'), st SET('a','b','c'), bt BIT(10), js `+jsonType+`
	)`)
	start := binlogStart(t, c)
	mustExec(t, c, "SET time_zone = '+00:00'")
	mustExec(t, c, "BEGIN")
	mustExec(t, c, `INSERT INTO binlog_types VALUES (1, -5, 65535, -8388608, 18446744073709551615,
		1.5, -2.25, '-12345678901234.123456', -99999,
		2024, '2024-02-29', '-838:59:58.5', '2024-02-29 13:14:15.123456', '2024-02-29 13:14:15.12',
		'héllo', 'ab', 'long text', X'00FF', X'0102',
		'green', 'a,c', b'1000000001', '{"k": [1, 2.5, "x", null, true], "n": {"a": "b"}}')`)
	mustExec(t, c, "INSERT INTO binlog_types (id) VALUES (2)")
	mustExec(t, c, "UPDATE binlog_types SET vc = 'changed', ti = NULL WHERE id = 1")
	mustExec(t, c, "DELETE FROM binlog_types WHERE id = 2")
	mustExec(t, c, "COMMIT")

	events, d := readStream(t, BinlogDumpOptions{ServerID: 4242, File: start.File, Position: start.Pos, NonBlocking: true}, nil)
	var rows []*binlog.RowsEvent
	var sawFormat bool
	for _, e := range events {
		switch e := e.(type) {
		case *binlog.FormatDescriptionEvent:
			sawFormat = true
		case *binlog.RowsEvent:
			if e.Table.Name == "binlog_types" {
				rows = append(rows, e)
			}
		}
	}
	if !sawFormat {
		t.Fatal("no format description")
	}
	if len(rows) != 4 {
		t.Fatalf("%d rows events, want 4", len(rows))
	}
	table := rows[0].Table
	if !table.FullMetadata || table.Columns[1].Name != "ti" || len(table.PrimaryKey) != 1 || table.PrimaryKey[0] != 0 {
		t.Fatalf("table metadata: %+v", table)
	}
	ins, ok := table.Map(rows[0].Rows[0].After)
	if !ok {
		t.Fatal("no column names")
	}
	want := map[string]string{
		"id": "1", "ti": "-5", "su": "65535", "mi": "-8388608", "bu": "18446744073709551615",
		"f": "1.5", "d": "-2.25", "dec1": "-12345678901234.123456", "dec2": "-99999",
		"y": "2024", "dt": "2024-02-29", "tm": "-838:59:58.500", "dtm": "2024-02-29 13:14:15.123456",
		"ts": "2024-02-29 13:14:15.12", "vc": "héllo", "ch": "ab", "tx": "long text",
		"bl": "[0 255]", "bn": "[1 2]", "en": "green", "st": "a,c", "bt": "513",
	}
	for name, w := range want {
		if got := fmt.Sprint(ins[name]); got != w {
			t.Errorf("%s = %q (%T), want %q", name, got, ins[name], w)
		}
	}
	js := fmt.Sprint(ins["js"])
	if !c.MariaDB() {
		if js != `{"k": [1, 2.5, "x", null, true], "n": {"a": "b"}}` {
			t.Errorf("js = %s", js)
		}
	}
	if _, ok := ins["su"].(uint64); !ok {
		t.Errorf("SMALLINT UNSIGNED is %T, want uint64", ins["su"])
	}
	if rows[1].Op != binlog.Insert || rows[1].Rows[0].After[1] != nil {
		t.Errorf("second insert: %+v", rows[1])
	}
	up := rows[2]
	if up.Op != binlog.Update || up.Rows[0].Before[14] != "héllo" || up.Rows[0].After[14] != "changed" || up.Rows[0].After[1] != nil {
		t.Errorf("update: %+v", up.Rows[0])
	}
	if rows[3].Op != binlog.Delete || rows[3].Rows[0].Before[0] != int64(2) {
		t.Errorf("delete: %+v", rows[3].Rows[0])
	}
	if pos := d.Position(); pos.File == "" || pos.Pos <= start.Pos {
		t.Errorf("position %v did not move past %v", pos, start)
	}
}

// A stream started from where an earlier one ended resumes after it, and
// one started from a GTID set after the transactions in it.
func TestLiveBinlogResume(t *testing.T) {
	c := connect(t)
	ctx := t.Context()
	start := binlogStart(t, c)
	mustExec(t, c, "DROP TABLE IF EXISTS binlog_resume")
	mustExec(t, c, "CREATE TABLE binlog_resume (id INT PRIMARY KEY)")
	mustExec(t, c, "INSERT INTO binlog_resume VALUES (1)")
	_, d := readStream(t, BinlogDumpOptions{ServerID: 4243, File: start.File, Position: start.Pos, NonBlocking: true}, nil)
	mustExec(t, c, "INSERT INTO binlog_resume VALUES (2)")
	pos := d.Position()
	events, _ := readStream(t, BinlogDumpOptions{ServerID: 4243, File: pos.File, Position: pos.Pos, NonBlocking: true}, nil)
	if ids := insertedIDs(events, "binlog_resume"); fmt.Sprint(ids) != "[2]" {
		t.Errorf("resumed from %v: inserted %v, want [2]", pos, ids)
	}

	gtids := d.GTIDSet()
	if gtids.Empty() {
		var mode string
		if !c.MariaDB() {
			_ = c.QueryRow(ctx, "SELECT @@gtid_mode").Scan(&mode)
		}
		t.Skipf("no GTIDs (gtid_mode %q)", mode)
	}
	// The decoder's set holds only what the stream saw; the server needs
	// everything before it too.
	var executed string
	q := "SELECT @@gtid_executed"
	if c.MariaDB() {
		q = "SELECT @@gtid_binlog_pos"
	}
	if err := c.QueryRow(ctx, q).Scan(&executed); err != nil {
		t.Fatal(err)
	}
	mustExec(t, c, "INSERT INTO binlog_resume VALUES (3)")
	seed, err := binlog.ParseGTIDSet(executed)
	if err != nil {
		t.Fatal(err)
	}
	events, d2 := readStream(t, BinlogDumpOptions{ServerID: 4243, GTIDSet: seed.String(), NonBlocking: true}, seed)
	if ids := insertedIDs(events, "binlog_resume"); fmt.Sprint(ids) != "[3]" {
		t.Errorf("resumed after %s: inserted %v, want [3]", executed, ids)
	}
	if d2.GTIDSet().String() == seed.String() {
		t.Errorf("the GTID set did not grow past %s", seed)
	}
}

func insertedIDs(events []binlog.Event, table string) []any {
	var ids []any
	for _, e := range events {
		if r, ok := e.(*binlog.RowsEvent); ok && r.Table.Name == table && r.Op == binlog.Insert {
			for _, row := range r.Rows {
				ids = append(ids, row.After[0])
			}
		}
	}
	return ids
}

// A stream with a heartbeat period sends heartbeats once it is idle, and a
// context that ends mid-read closes the connection.
func TestLiveBinlogHeartbeat(t *testing.T) {
	c := connect(t)
	start := binlogStart(t, c)
	s := connect(t)
	ctx := t.Context()
	if err := s.StartBinlogDump(ctx, BinlogDumpOptions{ServerID: 4244, File: start.File, Position: start.Pos, HeartbeatPeriod: 200 * time.Millisecond}); err != nil {
		t.Fatal(err)
	}
	d := binlog.NewDecoder()
	deadline, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	for {
		raw, err := s.ReadBinlogEvent(deadline)
		if err != nil {
			t.Fatal(err)
		}
		e, err := d.Decode(raw)
		if err != nil {
			t.Fatal(err)
		}
		if _, ok := e.(*binlog.HeartbeatEvent); ok {
			break
		}
	}
	short, cancel2 := context.WithTimeout(ctx, 50*time.Millisecond)
	defer cancel2()
	for {
		_, err := s.ReadBinlogEvent(short)
		if err == nil {
			continue
		}
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("read past the deadline: %v", err)
		}
		break
	}
	if !s.IsClosed() {
		t.Error("the connection is open after an interrupted read")
	}
}

func TestLiveBinlogBadStart(t *testing.T) {
	c := connect(t)
	binlogStart(t, c)
	s := connect(t)
	err := s.StartBinlogDump(t.Context(), BinlogDumpOptions{ServerID: 4245, File: "no-such-file.000001", Position: 4})
	if err == nil {
		_, err = s.ReadBinlogEvent(t.Context())
	}
	var e *Error
	if !errors.As(err, &e) {
		t.Fatalf("got %v, want a server error", err)
	}
	if !strings.Contains(strings.ToLower(e.Message), "binlog") && !strings.Contains(strings.ToLower(e.Message), "log") {
		t.Logf("server said: %v", e)
	}
	if err := s.StartBinlogDump(t.Context(), BinlogDumpOptions{}); !errors.Is(err, ErrBinlogDump) && !errors.Is(err, ErrClosed) {
		t.Errorf("no ServerID: %v", err)
	}
}
