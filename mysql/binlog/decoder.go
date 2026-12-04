// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"encoding/binary"
	"hash/crc32"
	"strconv"
	"strings"
)

// Decoder decodes the events of one stream, in order.
//
// It remembers the format the stream's FormatDescriptionEvent announced, the
// tables its table maps described, the file it is in, and where the last
// transaction ended. One Decoder serves one stream and is not safe for
// concurrent use.
type Decoder struct {
	format   *FormatDescriptionEvent
	checksum ChecksumAlgorithm
	tables   map[uint64]*Table

	file string
	// committed is the position after the last transaction or statement the
	// stream ended.
	committed Position
	inTxn     bool

	gtids        *GTIDSet
	pendingSID   [16]byte
	pendingGNO   int64
	pendingMaria MariaDBGTID
	pending      byte // 0 none, 'm' MySQL, 'a' MariaDB
}

// NewDecoder returns a Decoder for a stream that has not started.
func NewDecoder() *Decoder {
	return &Decoder{tables: make(map[uint64]*Table), checksum: ChecksumUndefined, gtids: &GTIDSet{}}
}

// SetGTIDSet seeds the transactions already applied, the set the stream was
// started after, so that GTIDSet is a whole set to start the next one after.
func (d *Decoder) SetGTIDSet(set *GTIDSet) { d.gtids = set.Clone() }

// GTIDSet returns the seed set and every transaction the stream has ended
// since, a copy the caller may keep. A new stream started after it resumes
// with the next transaction.
func (d *Decoder) GTIDSet() *GTIDSet { return d.gtids.Clone() }

// Position returns where the last transaction the stream ended stops, or, at
// the start, where the stream started. A new stream started there resumes
// with the next transaction.
func (d *Decoder) Position() Position { return d.committed }

// InTransaction reports whether the stream is inside a transaction: past its
// start and short of its end.
func (d *Decoder) InTransaction() bool { return d.inTxn }

// Format returns the stream's format description, nil before it.
func (d *Decoder) Format() *FormatDescriptionEvent { return d.format }

// Table returns a table the stream has mapped, by id, until the end of the
// transaction that mapped it.
func (d *Decoder) Table(id uint64) (*Table, bool) {
	t, ok := d.tables[id]
	return t, ok
}

// Decode decodes one event: a whole event as mysql.Conn.ReadBinlogEvent
// returns it, header first. The event is not retained; what Decode returns is
// the caller's.
func (d *Decoder) Decode(event []byte) (Event, error) {
	h, ok := parseHeader(event)
	if !ok || h.Size != uint32(len(event)) {
		return nil, ErrMalformed
	}
	if h.Type == FormatDescriptionType {
		return d.formatDescription(h, event)
	}
	switch d.checksum {
	case ChecksumCRC32:
		if !verify(event) {
			return nil, ErrChecksum
		}
		event = event[:len(event)-4]
	case ChecksumUndefined:
		// Before the format description, which says, comes the Rotate
		// the server makes up for the stream. It carries a checksum if
		// the stream does: one that matches says so.
		if len(event) >= HeaderSize+4 && verify(event) {
			event = event[:len(event)-4]
		}
	}
	body := event[HeaderSize:]
	switch h.Type {
	case RotateEventType:
		return d.rotate(h, body)
	case QueryEventType:
		return d.query(h, body)
	case XIDEventType:
		if len(body) < 8 {
			return nil, ErrMalformed
		}
		e := &XIDEvent{Header: h, XID: binary.LittleEndian.Uint64(body)}
		d.endTransaction(h)
		return e, nil
	case XAPrepareEvent:
		d.endTransaction(h)
		return raw(h, body), nil
	case TableMapEventType:
		t, ok := parseTableMap(body, d.idLength(TableMapEventType))
		if !ok {
			return nil, ErrMalformed
		}
		d.tables[t.ID] = t
		return &TableMapEvent{Header: h, Table: t}, nil
	case WriteRowsEventV1, WriteRowsEventV2:
		return d.parseRows(h, Insert, body, d.idLength(h.Type), h.Type == WriteRowsEventV2)
	case UpdateRowsEventV1, UpdateRowsEventV2:
		return d.parseRows(h, Update, body, d.idLength(h.Type), h.Type == UpdateRowsEventV2)
	case DeleteRowsEventV1, DeleteRowsEventV2:
		return d.parseRows(h, Delete, body, d.idLength(h.Type), h.Type == DeleteRowsEventV2)
	case GTIDEventType, AnonymousGTIDEvent:
		return d.gtid(h, body)
	case PreviousGTIDsEventType:
		set, ok := decodeGTIDSet(body)
		if !ok {
			return nil, ErrMalformed
		}
		return &PreviousGTIDsEvent{Header: h, Set: set}, nil
	case MariaDBGTIDEventType:
		return d.mariaGTID(h, body)
	case MariaDBGTIDListEventType:
		return mariaGTIDList(h, body)
	case HeartbeatEventType:
		return &HeartbeatEvent{Header: h, File: string(body)}, nil
	case HeartbeatEventV2:
		return &HeartbeatEvent{Header: h}, nil
	case RowsQueryEventType:
		if len(body) < 1 {
			return nil, ErrMalformed
		}
		return &RowsQueryEvent{Header: h, Query: string(body[1:])}, nil
	case MariaDBAnnotateRows:
		return &RowsQueryEvent{Header: h, Query: string(body)}, nil
	case TransactionPayloadEvent, PartialUpdateRowsEvent, MariaDBQueryCompressed,
		MariaDBWriteRowsCompV1, MariaDBUpdateRowsCompV1, MariaDBDeleteRowsCompV1,
		MariaDBWriteRowsComp, MariaDBUpdateRowsComp, MariaDBDeleteRowsComp,
		WriteRowsEventV0, UpdateRowsEventV0, DeleteRowsEventV0:
		return nil, unsupported(h.Type)
	}
	return raw(h, body), nil
}

func unsupported(t EventType) error {
	return &unsupportedError{t}
}

type unsupportedError struct{ t EventType }

func (e *unsupportedError) Error() string { return ErrUnsupported.Error() + ": " + e.t.String() }
func (e *unsupportedError) Unwrap() error { return ErrUnsupported }

func raw(h Header, body []byte) *RawEvent {
	return &RawEvent{Header: h, Data: append([]byte(nil), body...)}
}

// verify checks an event's trailing CRC32 against the rest of it.
func verify(event []byte) bool {
	n := len(event) - 4
	return n >= 0 && crc32.ChecksumIEEE(event[:n]) == binary.LittleEndian.Uint32(event[n:])
}

// postHeaderLength is the length of an event type's fixed part, as the
// format description says, or -1 when it does not.
func (d *Decoder) postHeaderLength(t EventType) int {
	if d.format == nil || t == 0 || int(t) > len(d.format.PostHeaderLengths) {
		return -1
	}
	return int(d.format.PostHeaderLengths[t-1])
}

// idLength is how many bytes a table id takes in events of type t: 4 before
// MySQL 5.1.4, whose table map and rows events had a post header of 6, else 6.
func (d *Decoder) idLength(t EventType) int {
	if d.postHeaderLength(t) == 6 {
		return 4
	}
	return 6
}

func (d *Decoder) formatDescription(h Header, event []byte) (Event, error) {
	body := event[HeaderSize:]
	if len(body) < 2+50+4+1 {
		return nil, ErrMalformed
	}
	e := &FormatDescriptionEvent{
		Header:          h,
		BinlogVersion:   binary.LittleEndian.Uint16(body),
		ServerVersion:   strings.TrimRight(string(body[2:52]), "\x00"),
		CreateTimestamp: binary.LittleEndian.Uint32(body[52:]),
		HeaderLength:    body[56],
		Checksum:        ChecksumUndefined,
	}
	if e.BinlogVersion != 4 || e.HeaderLength != HeaderSize {
		return nil, ErrMalformed
	}
	lengths := body[57:]
	if checksumAware(e.ServerVersion) {
		if len(lengths) < 5 {
			return nil, ErrMalformed
		}
		e.Checksum = ChecksumAlgorithm(lengths[len(lengths)-5])
		lengths = lengths[:len(lengths)-5]
		if e.Checksum == ChecksumCRC32 && !verify(event) {
			return nil, ErrChecksum
		}
		if e.Checksum != ChecksumOff && e.Checksum != ChecksumCRC32 {
			return nil, ErrMalformed
		}
	}
	e.PostHeaderLengths = append([]byte(nil), lengths...)
	// A format description that is not the stream's own, but one a file
	// starts with, is sent again at each rotation; either way it is the
	// format from here on.
	d.format = e
	d.checksum = e.Checksum
	if d.checksum == ChecksumUndefined {
		d.checksum = ChecksumOff
	}
	return e, nil
}

// checksumAware reports whether a server of this version writes the checksum
// algorithm into its format description: MySQL 5.6.1 and later.
func checksumAware(version string) bool {
	var parts [3]int
	i := 0
	for _, f := range strings.SplitN(version, ".", 3) {
		end := 0
		for end < len(f) && f[end] >= '0' && f[end] <= '9' {
			end++
		}
		parts[i], _ = strconv.Atoi(f[:end])
		i++
	}
	switch {
	case parts[0] != 5:
		return parts[0] > 5
	case parts[1] != 6:
		return parts[1] > 6
	}
	return parts[2] >= 1
}

func (d *Decoder) rotate(h Header, body []byte) (Event, error) {
	if len(body) < 8 {
		return nil, ErrMalformed
	}
	e := &RotateEvent{Header: h, Position: binary.LittleEndian.Uint64(body), File: string(body[8:])}
	d.file = e.File
	if !d.inTxn {
		d.committed = Position{File: e.File, Pos: e.Position}
	}
	return e, nil
}

func (d *Decoder) query(h Header, body []byte) (Event, error) {
	post := d.postHeaderLength(QueryEventType)
	if post < 0 {
		post = 13
	}
	r := reader{b: body}
	e := &QueryEvent{Header: h, ThreadID: r.u32(), ExecTime: r.u32()}
	schemaLen := int(r.u8())
	e.ErrorCode = r.u16()
	statusLen := 0
	if post >= 13 {
		statusLen = int(r.u16())
	}
	r.take(post - 13)
	r.take(statusLen)
	e.Schema = string(r.take(schemaLen))
	r.u8()
	if r.bad {
		return nil, ErrMalformed
	}
	e.Query = string(r.rest())
	switch q := strings.ToUpper(strings.TrimSpace(e.Query)); {
	case q == "BEGIN" || strings.HasPrefix(q, "XA START"):
		d.inTxn = true
	case q == "COMMIT" || q == "ROLLBACK" || strings.HasPrefix(q, "XA PREPARE"):
		d.endTransaction(h)
	default:
		// A statement outside a transaction, DDL above all, is a group
		// of its own.
		if !d.inTxn {
			d.endTransaction(h)
		}
	}
	return e, nil
}

// endTransaction moves the resumable position and GTID set past the event
// that ended a transaction, and forgets the transaction's table maps.
func (d *Decoder) endTransaction(h Header) {
	d.inTxn = false
	if h.LogPos != 0 {
		d.committed = Position{File: d.file, Pos: uint64(h.LogPos)}
	}
	switch d.pending {
	case 'm':
		d.gtids.AddMySQL(d.pendingSID, d.pendingGNO)
	case 'a':
		d.gtids.AddMariaDB(d.pendingMaria)
	}
	d.pending = 0
	clear(d.tables)
}

func (d *Decoder) gtid(h Header, body []byte) (Event, error) {
	r := reader{b: body}
	e := &GTIDEvent{Header: h, Flags: r.u8()}
	copy(e.SID[:], r.take(16))
	e.GNO = int64(r.u64())
	if r.bad {
		return nil, ErrMalformed
	}
	if len(r.b) >= 17 && r.b[0] == 2 {
		r.u8()
		e.LastCommitted, e.SequenceNumber = int64(r.u64()), int64(r.u64())
	}
	d.pending = 0
	if h.Type == GTIDEventType {
		d.pending, d.pendingSID, d.pendingGNO = 'm', e.SID, e.GNO
	}
	return e, nil
}

func (d *Decoder) mariaGTID(h Header, body []byte) (Event, error) {
	r := reader{b: body}
	e := &MariaDBGTIDEvent{Header: h}
	e.GTID.Sequence = r.u64()
	e.GTID.Domain = r.u32()
	e.GTID.ServerID = h.ServerID
	e.Flags = r.u8()
	if e.Flags&0x02 != 0 {
		e.CommitID = r.u64()
	}
	if r.bad {
		return nil, ErrMalformed
	}
	d.pending, d.pendingMaria = 'a', e.GTID
	if !e.Standalone() {
		d.inTxn = true
	}
	return e, nil
}

func mariaGTIDList(h Header, body []byte) (Event, error) {
	r := reader{b: body}
	n := int(r.u32() & 0x0fffffff)
	if n > len(r.b)/16 {
		return nil, ErrMalformed
	}
	e := &MariaDBGTIDListEvent{Header: h, GTIDs: make([]MariaDBGTID, n)}
	for i := range e.GTIDs {
		e.GTIDs[i] = MariaDBGTID{Domain: r.u32(), ServerID: r.u32(), Sequence: r.u64()}
	}
	if r.bad {
		return nil, ErrMalformed
	}
	return e, nil
}
