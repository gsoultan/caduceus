// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package benchmarks

import (
	"context"
	"os"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/gsoultan/caduceus"
	"github.com/gsoultan/caduceus/replication"
	"github.com/gsoultan/caduceus/wire"
	"github.com/jackc/pglogrepl"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgproto3"
)

// A replication backlog drained through a logical slot: 500,000 rows each
// inserted and then updated, a million changes, written before the stream
// starts so that only the reader is timed. Each change is parsed down to its
// pgoutput message, and the position confirmed once a second, as a consumer
// would. It needs wal_level=logical and takes seconds an iteration, so it runs
// only when CADUCEUS_BENCH_CDC is set:
//
//	CADUCEUS_BENCH_CDC=1 go test -run='^$' -bench=CDCDrain -benchtime=3x ./

const cdcRows = 500_000

type drain struct {
	changes        int
	elapsed        time.Duration
	cpu            int64
	allocs, memory uint64
}

func (d *drain) start() func() {
	var before runtime.MemStats
	runtime.ReadMemStats(&before)
	begin, cpu := time.Now(), processCPU()
	return func() {
		d.elapsed += time.Since(begin)
		d.cpu += processCPU() - cpu
		var after runtime.MemStats
		runtime.ReadMemStats(&after)
		d.allocs += after.Mallocs - before.Mallocs
		d.memory += after.TotalAlloc - before.TotalAlloc
	}
}

func (d *drain) report(b *testing.B) {
	b.ReportMetric(0, "ns/op")
	b.ReportMetric(float64(d.changes)/d.elapsed.Seconds(), "changes/s")
	b.ReportMetric(float64(d.cpu)/float64(d.changes), "cpu-ns/change")
	b.ReportMetric(float64(d.allocs)/float64(d.changes), "allocs/change")
	b.ReportMetric(float64(d.memory)/float64(d.changes), "B/change")
}

// backlog makes a table, a publication and a slot, and writes the backlog. The
// slot is created first, so that it holds every change.
func backlog(b *testing.B, ctx context.Context, sql *caduceus.Conn, create func(slot string)) (slot, publication string) {
	b.Helper()
	suffix := strconv.FormatInt(time.Now().UnixNano(), 36)
	table := "bench_cdc_" + suffix
	slot, publication = "bench_cdcslot_"+suffix, "bench_cdcpub_"+suffix
	if _, err := sql.Exec(ctx, "CREATE TABLE "+table+" (id int8 PRIMARY KEY, note text, amount numeric, at timestamptz, doc jsonb); CREATE PUBLICATION "+publication+" FOR TABLE "+table); err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		_, _ = sql.Exec(context.Background(), "DROP PUBLICATION IF EXISTS "+publication+"; DROP TABLE IF EXISTS "+table)
	})
	create(slot)
	for i := 0; i < cdcRows; i += 1000 {
		if _, err := sql.Exec(ctx, "INSERT INTO "+table+" SELECT g, 'note-'||g, g*1.25, now(), jsonb_build_object('g', g, 'tags', jsonb_build_array('a','b')) FROM generate_series($1::int8, $1::int8+999) g", int64(i)); err != nil {
			b.Fatal(err)
		}
		if _, err := sql.Exec(ctx, "UPDATE "+table+" SET note = note||'!' WHERE id >= $1 AND id < $1+1000", int64(i)); err != nil {
			b.Fatal(err)
		}
	}
	return slot, publication
}

func BenchmarkCDCDrain(b *testing.B) {
	if os.Getenv("CADUCEUS_BENCH_CDC") == "" {
		b.Skip("set CADUCEUS_BENCH_CDC=1 to run the replication drain benchmarks")
	}
	url := dsn(b)
	ctx := context.Background()
	sql, err := caduceus.Connect(ctx, url, caduceus.Options{})
	if err != nil {
		b.Fatal(err)
	}
	defer sql.Close(ctx)

	b.Run("caduceus", func(b *testing.B) {
		var d drain
		for range b.N {
			config, err := wire.ParseConfig(url)
			if err != nil {
				b.Fatal(err)
			}
			config.RuntimeParams["replication"] = "database"
			walsender, err := wire.Connect(ctx, config)
			if err != nil {
				b.Fatal(err)
			}
			slot, publication := backlog(b, ctx, sql, func(slot string) {
				if _, err := replication.CreateReplicationSlot(ctx, walsender, slot, "pgoutput", replication.SlotOptions{Temporary: true, Snapshot: "noexport"}); err != nil {
					b.Fatal(err)
				}
			})
			args := replication.PgoutputOptions{ProtoVersion: 1, Publications: []string{publication}}.Args()
			if err := replication.StartReplication(ctx, walsender, slot, 0, replication.StartOptions{PluginArgs: args}); err != nil {
				b.Fatal(err)
			}
			stop := d.start()
			var commitEnd replication.LSN
			changes, confirmed := 0, time.Now()
			for changes < 2*cdcRows {
				_ = walsender.NetConn().SetReadDeadline(time.Now().Add(30 * time.Second))
				kind, body, err := walsender.Receive()
				if err != nil {
					b.Fatal(err)
				}
				if kind != wire.MsgCopyData || len(body) == 0 || body[0] == replication.PrimaryKeepalive {
					continue
				}
				record, err := replication.ParseXLogData(body)
				if err != nil {
					b.Fatal(err)
				}
				message, err := replication.ParseMessage(record.Data, false)
				if err != nil {
					b.Fatal(err)
				}
				switch m := message.(type) {
				case *replication.InsertMessage, *replication.UpdateMessage:
					changes++
				case *replication.CommitMessage:
					commitEnd = m.TransactionEndLSN
				}
				if time.Since(confirmed) > time.Second {
					if err := replication.SendStandbyStatusUpdate(ctx, walsender, replication.StandbyStatusUpdate{WALWritePosition: commitEnd, WALFlushPosition: commitEnd, WALApplyPosition: commitEnd}); err != nil {
						b.Fatal(err)
					}
					confirmed = time.Now()
				}
			}
			stop()
			d.changes += changes
			_ = walsender.Close(ctx)
		}
		d.report(b)
	})

	b.Run("pglogrepl", func(b *testing.B) {
		var d drain
		for range b.N {
			walsender, err := pgconn.Connect(ctx, url+replicationParam(url))
			if err != nil {
				b.Fatal(err)
			}
			slot, publication := backlog(b, ctx, sql, func(slot string) {
				if _, err := pglogrepl.CreateReplicationSlot(ctx, walsender, slot, "pgoutput", pglogrepl.CreateReplicationSlotOptions{Temporary: true, SnapshotAction: "NOEXPORT_SNAPSHOT"}); err != nil {
					b.Fatal(err)
				}
			})
			if err := pglogrepl.StartReplication(ctx, walsender, slot, 0, pglogrepl.StartReplicationOptions{PluginArgs: []string{"proto_version '1'", "publication_names '" + publication + "'"}}); err != nil {
				b.Fatal(err)
			}
			stop := d.start()
			var commitEnd pglogrepl.LSN
			changes, confirmed := 0, time.Now()
			for changes < 2*cdcRows {
				deadline, cancel := context.WithTimeout(ctx, 30*time.Second)
				raw, err := walsender.ReceiveMessage(deadline)
				cancel()
				if err != nil {
					b.Fatal(err)
				}
				data, ok := raw.(*pgproto3.CopyData)
				if !ok || len(data.Data) == 0 || data.Data[0] == pglogrepl.PrimaryKeepaliveMessageByteID {
					continue
				}
				record, err := pglogrepl.ParseXLogData(data.Data[1:])
				if err != nil {
					b.Fatal(err)
				}
				message, err := pglogrepl.Parse(record.WALData)
				if err != nil {
					b.Fatal(err)
				}
				switch m := message.(type) {
				case *pglogrepl.InsertMessage, *pglogrepl.UpdateMessage:
					changes++
				case *pglogrepl.CommitMessage:
					commitEnd = m.TransactionEndLSN
				}
				if time.Since(confirmed) > time.Second {
					if err := pglogrepl.SendStandbyStatusUpdate(ctx, walsender, pglogrepl.StandbyStatusUpdate{WALWritePosition: commitEnd}); err != nil {
						b.Fatal(err)
					}
					confirmed = time.Now()
				}
			}
			stop()
			d.changes += changes
			_ = walsender.Close(ctx)
		}
		d.report(b)
	})
}

// replicationParam is what to add to a URL for a logical walsender.
func replicationParam(url string) string {
	if strings.Contains(url, "?") {
		return "&replication=database"
	}
	return "?replication=database"
}
