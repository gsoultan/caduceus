// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"database/sql"
	"errors"
	"fmt"
	"time"
)

// receive reads packets until one its caller handles: Data, whose block it
// reads into b, EndOfStream or Pong. An Exception ends the exchange and
// comes back as the error, with the connection still good.
func (c *Conn) receive(b *block) (uint64, error) {
	for {
		packet, err := c.uvarint()
		if err != nil {
			return 0, err
		}
		switch packet {
		case serverData:
			if err := c.skipString(); err != nil {
				return 0, err
			}
			if c.compress {
				return packet, c.readCompressed(b)
			}
			return packet, c.readBlock(b)
		case serverEndOfStream, serverPong:
			return packet, nil
		case serverException:
			err := c.exception()
			var e *Exception
			if !errors.As(err, &e) {
				return 0, err
			}
			return packet, e
		case serverProgress:
			err = c.readProgress()
		case serverProfileInfo:
			err = c.readProfileInfo()
		case serverProfileEvents:
			if err = c.skipString(); err == nil {
				if err = c.readBlock(&c.aside); err == nil {
					c.countInserted(&c.aside)
				}
			}
		case serverTotals, serverExtremes, serverLog:
			if err = c.skipString(); err == nil {
				if c.compress && compressed(packet) {
					err = c.readCompressed(&c.aside)
				} else {
					err = c.readBlock(&c.aside)
				}
			}
		case serverTableColumns:
			if err = c.skipString(); err == nil {
				err = c.skipString()
			}
		case serverPartUUIDs:
			var n int
			if n, err = c.count(c.maxBlock / 16); err == nil {
				err = c.skip(16 * n)
			}
		default:
			return 0, c.fail(fmt.Errorf("clickhouse: unexpected packet %d: %w", packet, ErrMalformed))
		}
		if err != nil {
			return 0, err
		}
	}
}

func (c *Conn) skipString() error {
	_, err := c.bytes()
	return err
}

func (c *Conn) readProgress() error {
	var v [7]uint64
	n := 3
	if c.revision >= revClientWriteInfo {
		n = 5
	}
	if c.revision >= revElapsedInProgress {
		n = 6
	}
	for i := range n {
		x, err := c.uvarint()
		if err != nil {
			return err
		}
		v[i] = x
	}
	p := &c.progress
	p.ReadRows += v[0]
	p.ReadBytes += v[1]
	p.TotalRows = max(p.TotalRows, v[2])
	p.WrittenRows += v[3]
	p.WrittenBytes += v[4]
	p.Elapsed += time.Duration(v[5])
	return nil
}

func (c *Conn) readProfileInfo() error {
	// rows, blocks, bytes, applied_limit, rows_before_limit,
	// calculated_rows_before_limit.
	for _, varint := range [...]bool{true, true, true, false, true, false} {
		var err error
		if varint {
			_, err = c.uvarint()
		} else {
			err = c.skip(1)
		}
		if err != nil {
			return err
		}
	}
	return nil
}

// countInserted adds the InsertedRows of a block of profile events to the
// progress, the only report of the rows an INSERT of blocks wrote, and
// AsyncInsertQuery, which says the server took the INSERT as an asynchronous
// insert and will report no rows for it.
func (c *Conn) countInserted(b *block) {
	name, value := -1, -1
	for i, col := range b.columns {
		switch col.Name {
		case "name":
			name = i
		case "value":
			value = i
		}
	}
	if name < 0 || value < 0 {
		return
	}
	var key sql.RawBytes
	for i := range b.rows {
		if scanInto(b.decoders[name], b.data, i, &key) != nil {
			continue
		}
		var counter *uint64
		switch string(key) {
		case "InsertedRows":
			counter = &c.progress.InsertedRows
		case "AsyncInsertQuery":
			counter = &c.progress.AsyncInserts
		default:
			continue
		}
		var n int64
		if scanInto(b.decoders[value], b.data, i, &n) == nil && n > 0 {
			*counter += uint64(n)
		}
	}
}
