// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"context"
	"encoding/binary"
	"errors"
	"io"
	"strconv"
	"time"

	"github.com/gsoultan/caduceus/mysql/binlog"
)

// Replication commands.
const (
	comBinlogDump     byte = 0x12
	comRegisterSlave  byte = 0x15
	comBinlogDumpGTID byte = 0x1e
)

// COM_BINLOG_DUMP and COM_BINLOG_DUMP_GTID flags.
const (
	binlogDumpNonBlock    uint16 = 0x01
	binlogThroughPosition uint16 = 0x02
	binlogThroughGTID     uint16 = 0x04
)

// mariaDBSlaveCapabilityGTID is the replica capability that makes MariaDB
// send GTID events as they are, rather than rewritten as BEGIN.
const mariaDBSlaveCapabilityGTID = 4

// BinlogDumpOptions say where a binary log stream starts and how it behaves.
type BinlogDumpOptions struct {
	// ServerID is the id the connection replicates as. It must be non-zero
	// and differ from the server's and every other replica's: a server ends
	// the older of two streams with the same id.
	ServerID uint32

	// File and Position start the stream at an event of a binary log file,
	// as SHOW BINARY LOG STATUS (SHOW MASTER STATUS before MySQL 8.2) or a
	// binlog.Decoder's Position says. An empty File starts at the oldest
	// file the server has; a zero Position means 4, the first event.
	File     string
	Position uint64

	// GTIDSet, if set, starts the stream after these transactions instead,
	// and File and Position are ignored: MySQL's gtid_executed form, which
	// needs gtid_mode ON, or MariaDB's gtid_slave_pos form, as a
	// binlog.Decoder's GTIDSet returns them.
	GTIDSet string

	// NonBlocking ends the stream with io.EOF once it reaches the end of the
	// last file, instead of waiting for more.
	NonBlocking bool

	// HeartbeatPeriod, if set, makes the server send a heartbeat event when
	// it has had nothing to send for that long, so that a reader with a
	// deadline can tell an idle server from a dead one.
	HeartbeatPeriod time.Duration

	// Hostname and Port are what the server lists for this replica in SHOW
	// REPLICAS. They are optional.
	Hostname string
	Port     uint16
}

// ErrBinlogDump is returned by StartBinlogDump for options it refuses.
var ErrBinlogDump = errors.New("mysql: binlog dump needs a non-zero ServerID and a position below 4 GiB without GTIDs")

// StartBinlogDump turns the connection into a binary log stream: the
// connection asks the server to send it every event from the start point on,
// as a replica does. The account needs the REPLICATION SLAVE privilege, and
// the server log_bin on; for change data capture, binlog_format ROW.
//
// The server checksums the events as its binlog_checksum says, and the stream
// announces it; a binlog.Decoder verifies and strips them. Read the events
// with ReadBinlogEvent. The connection carries nothing else from then on, and
// Close is the way to end it: dedicate a Conn to the stream rather than take
// one from a Pool.
func (c *Conn) StartBinlogDump(ctx context.Context, o BinlogDumpOptions) error {
	if o.ServerID == 0 || (o.GTIDSet == "" && o.Position > 0xffffffff) {
		return ErrBinlogDump
	}
	var gtids *binlog.GTIDSet
	if o.GTIDSet != "" {
		var err error
		if gtids, err = binlog.ParseGTIDSet(o.GTIDSet); err != nil {
			return err
		}
		if gtids.MariaDB() != c.mariaDB {
			return errors.New("mysql: GTIDSet is not in the server's GTID form")
		}
	}
	setup := "SET @master_binlog_checksum = @@global.binlog_checksum, @source_binlog_checksum = @@global.binlog_checksum"
	if o.HeartbeatPeriod > 0 {
		ns := strconv.FormatInt(int64(o.HeartbeatPeriod), 10)
		setup += ", @master_heartbeat_period = " + ns + ", @source_heartbeat_period = " + ns
	}
	if c.mariaDB {
		setup += ", @mariadb_slave_capability = " + strconv.Itoa(mariaDBSlaveCapabilityGTID)
		if gtids != nil {
			// The set is digits, dashes and commas, as String writes it.
			setup += ", @slave_connect_state = '" + gtids.String() + "', @slave_gtid_strict_mode = 0, @slave_gtid_ignore_duplicates = 0"
		}
	}
	if _, err := c.run(ctx, setup, nil); err != nil {
		return err
	}
	if err := c.registerReplica(ctx, o); err != nil {
		return err
	}
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	var flags uint16
	if o.NonBlocking {
		flags |= binlogDumpNonBlock
	}
	var buf []byte
	if gtids != nil && !c.mariaDB {
		buf = c.command(comBinlogDumpGTID)
		buf = binary.LittleEndian.AppendUint16(buf, flags|binlogThroughGTID)
		buf = binary.LittleEndian.AppendUint32(buf, o.ServerID)
		buf = binary.LittleEndian.AppendUint32(buf, 0) // no file name
		buf = binary.LittleEndian.AppendUint64(buf, 4)
		set := gtids.Encode()
		buf = binary.LittleEndian.AppendUint32(buf, uint32(len(set)))
		buf = append(buf, set...)
	} else {
		file, pos := o.File, o.Position
		if gtids != nil {
			// MariaDB starts from @slave_connect_state.
			file, pos = "", 4
		}
		if pos < 4 {
			pos = 4
		}
		buf = c.command(comBinlogDump)
		buf = binary.LittleEndian.AppendUint32(buf, uint32(pos))
		buf = binary.LittleEndian.AppendUint16(buf, flags)
		buf = binary.LittleEndian.AppendUint32(buf, o.ServerID)
		buf = append(buf, file...)
	}
	if err := c.send(buf); err != nil {
		return err
	}
	// From here the server streams; nothing else may use the connection,
	// and a context that ends mid-read closes it, with no KILL QUERY to
	// send: there is no statement to stop.
	c.open, c.dumping, c.killed = true, true, true
	return nil
}

// registerReplica sends COM_REGISTER_SLAVE, which lists the connection among
// the server's replicas.
func (c *Conn) registerReplica(ctx context.Context, o BinlogDumpOptions) error {
	if len(o.Hostname) > 255 {
		return ErrBinlogDump
	}
	if err := c.enter(ctx); err != nil {
		return err
	}
	defer c.leave()
	buf := c.command(comRegisterSlave)
	buf = binary.LittleEndian.AppendUint32(buf, o.ServerID)
	buf = append(buf, byte(len(o.Hostname)))
	buf = append(buf, o.Hostname...)
	buf = append(buf, 0, 0) // user and password, which the server ignores
	buf = binary.LittleEndian.AppendUint16(buf, o.Port)
	buf = binary.LittleEndian.AppendUint32(buf, 0) // replication rank
	buf = binary.LittleEndian.AppendUint32(buf, 0) // source id
	if err := c.send(buf); err != nil {
		return err
	}
	p, err := c.readPacket()
	if err != nil {
		return err
	}
	switch firstByte(p) {
	case headerOK:
		return nil
	case headerErr:
		return parseError(p)
	}
	return c.fail(ErrMalformed)
}

// ReadBinlogEvent returns the next event of the stream StartBinlogDump began:
// the whole event, header first, as a binlog.Decoder takes it. It is valid
// until the next read.
//
// With NonBlocking, the end of the logs is io.EOF; the server ends the session
// with the stream, so the connection is closed then too. An error the server sends, such as a start position
// it does not have, is an *Error and ends the stream and the connection. So
// does a context that ends during the read: start a new stream, on a new
// connection, from the decoder's Position or GTIDSet.
func (c *Conn) ReadBinlogEvent(ctx context.Context) ([]byte, error) {
	if c.closed.Load() {
		return nil, ErrClosed
	}
	if !c.dumping {
		return nil, errors.New("mysql: ReadBinlogEvent before StartBinlogDump")
	}
	if err := c.watcher.start(ctx, c.netConn); err != nil {
		return nil, err
	}
	defer c.leave()
	p, err := c.readPacket()
	if err != nil {
		return nil, err
	}
	switch firstByte(p) {
	case headerOK:
		if len(p) < 1+binlog.HeaderSize {
			return nil, c.fail(ErrMalformed)
		}
		return p[1:], nil
	case headerEOF:
		if len(p) < 9 {
			// The server ends the session with the stream.
			c.open = false
			if !c.closed.Swap(true) {
				_ = c.netConn.Close()
			}
			return nil, io.EOF
		}
	case headerErr:
		return nil, c.fail(parseError(p))
	}
	return nil, c.fail(ErrMalformed)
}
