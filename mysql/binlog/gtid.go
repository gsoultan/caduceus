// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package binlog

import (
	"encoding/binary"
	"encoding/hex"
	"slices"
	"strconv"
	"strings"
)

// GTIDSet is a set of transactions by global id: MySQL's, ranges of numbers
// per server UUID, or MariaDB's, the last sequence number per replication
// domain. Its String is what a new stream starts after.
//
// The zero value is an empty set of either kind, which takes the kind of the
// first GTID added.
type GTIDSet struct {
	mysql   map[[16]byte][]interval
	mariadb map[uint32]MariaDBGTID
}

// interval is a range of transaction numbers, end exclusive.
type interval struct{ start, end int64 }

// MariaDBGTID is MariaDB's global transaction id: domain-server-sequence.
type MariaDBGTID struct {
	Domain, ServerID uint32
	Sequence         uint64
}

// String formats the GTID as MariaDB does.
func (g MariaDBGTID) String() string {
	return strconv.FormatUint(uint64(g.Domain), 10) + "-" + strconv.FormatUint(uint64(g.ServerID), 10) + "-" + strconv.FormatUint(g.Sequence, 10)
}

// ParseGTIDSet parses MySQL's gtid_executed form, "uuid:1-5:7,uuid:1-3", or
// MariaDB's gtid_slave_pos form, "0-1-100,1-2-5". Whitespace and newlines,
// which the servers put in long sets, are ignored. MySQL 8.3's tagged GTIDs
// are not supported.
func ParseGTIDSet(s string) (*GTIDSet, error) {
	s = strings.Map(func(r rune) rune {
		switch r {
		case ' ', '\t', '\n', '\r':
			return -1
		}
		return r
	}, s)
	set := &GTIDSet{}
	if s == "" {
		return set, nil
	}
	mysql := strings.Contains(s, ":")
	for part := range strings.SplitSeq(s, ",") {
		if mysql {
			if err := set.parseMySQL(part); err != nil {
				return nil, err
			}
		} else if err := set.parseMariaDB(part); err != nil {
			return nil, err
		}
	}
	return set, nil
}

func (s *GTIDSet) parseMySQL(part string) error {
	fields := strings.Split(part, ":")
	if len(fields) < 2 {
		return ErrGTIDFormat
	}
	sid, ok := parseUUID(fields[0])
	if !ok {
		return ErrGTIDFormat
	}
	for _, f := range fields[1:] {
		lo, hi, found := strings.Cut(f, "-")
		start, err := strconv.ParseInt(lo, 10, 64)
		if err != nil || start < 1 {
			return ErrGTIDFormat
		}
		end := start
		if found {
			if end, err = strconv.ParseInt(hi, 10, 64); err != nil || end < start || end == 1<<63-1 {
				return ErrGTIDFormat
			}
		}
		s.addInterval(sid, interval{start, end + 1})
	}
	return nil
}

func (s *GTIDSet) parseMariaDB(part string) error {
	fields := strings.Split(part, "-")
	if len(fields) != 3 {
		return ErrGTIDFormat
	}
	domain, err1 := strconv.ParseUint(fields[0], 10, 32)
	server, err2 := strconv.ParseUint(fields[1], 10, 32)
	seq, err3 := strconv.ParseUint(fields[2], 10, 64)
	if err1 != nil || err2 != nil || err3 != nil {
		return ErrGTIDFormat
	}
	if s.mysql != nil {
		return ErrGTIDFormat
	}
	if s.mariadb == nil {
		s.mariadb = make(map[uint32]MariaDBGTID)
	}
	if _, dup := s.mariadb[uint32(domain)]; dup {
		return ErrGTIDFormat
	}
	s.mariadb[uint32(domain)] = MariaDBGTID{uint32(domain), uint32(server), seq}
	return nil
}

// MariaDB reports whether the set holds MariaDB GTIDs.
func (s *GTIDSet) MariaDB() bool { return s != nil && s.mariadb != nil }

// Empty reports whether the set holds nothing.
func (s *GTIDSet) Empty() bool { return s == nil || (len(s.mysql) == 0 && len(s.mariadb) == 0) }

// Clone returns a copy that shares nothing with s.
func (s *GTIDSet) Clone() *GTIDSet {
	c := &GTIDSet{}
	if s == nil {
		return c
	}
	if s.mysql != nil {
		c.mysql = make(map[[16]byte][]interval, len(s.mysql))
		for k, v := range s.mysql {
			c.mysql[k] = slices.Clone(v)
		}
	}
	if s.mariadb != nil {
		c.mariadb = make(map[uint32]MariaDBGTID, len(s.mariadb))
		for k, v := range s.mariadb {
			c.mariadb[k] = v
		}
	}
	return c
}

// AddMySQL adds one MySQL transaction.
func (s *GTIDSet) AddMySQL(sid [16]byte, gno int64) {
	if gno < 1 || gno == 1<<63-1 {
		return
	}
	s.addInterval(sid, interval{gno, gno + 1})
}

// AddMariaDB records a MariaDB GTID as its domain's last.
func (s *GTIDSet) AddMariaDB(g MariaDBGTID) {
	if s.mariadb == nil {
		s.mariadb = make(map[uint32]MariaDBGTID)
	}
	s.mariadb[g.Domain] = g
}

// addInterval adds a range, merging it with those it touches.
func (s *GTIDSet) addInterval(sid [16]byte, iv interval) {
	if s.mysql == nil {
		s.mysql = make(map[[16]byte][]interval)
	}
	list := s.mysql[sid]
	i, _ := slices.BinarySearchFunc(list, iv.start, func(e interval, t int64) int {
		switch {
		case e.end < t:
			return -1
		case e.start > t:
			return 1
		}
		return 0
	})
	// list[i:] are the intervals that do not end before iv starts.
	j := i
	for j < len(list) && list[j].start <= iv.end {
		iv.start = min(iv.start, list[j].start)
		iv.end = max(iv.end, list[j].end)
		j++
	}
	s.mysql[sid] = slices.Replace(list, i, j, iv)
}

// String formats the set as the server does: MySQL's UUIDs in order, MariaDB's
// domains in order.
func (s *GTIDSet) String() string {
	if s == nil {
		return ""
	}
	var b strings.Builder
	if s.mariadb != nil {
		domains := make([]uint32, 0, len(s.mariadb))
		for d := range s.mariadb {
			domains = append(domains, d)
		}
		slices.Sort(domains)
		for i, d := range domains {
			if i > 0 {
				b.WriteByte(',')
			}
			b.WriteString(s.mariadb[d].String())
		}
		return b.String()
	}
	for i, sid := range s.sids() {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(formatUUID(sid))
		for _, iv := range s.mysql[sid] {
			b.WriteByte(':')
			b.WriteString(strconv.FormatInt(iv.start, 10))
			if iv.end-1 > iv.start {
				b.WriteByte('-')
				b.WriteString(strconv.FormatInt(iv.end-1, 10))
			}
		}
	}
	return b.String()
}

func (s *GTIDSet) sids() [][16]byte {
	sids := make([][16]byte, 0, len(s.mysql))
	for sid := range s.mysql {
		sids = append(sids, sid)
	}
	slices.SortFunc(sids, func(a, b [16]byte) int { return strings.Compare(string(a[:]), string(b[:])) })
	return sids
}

// Encode returns a MySQL set in the binary form COM_BINLOG_DUMP_GTID and
// PREVIOUS_GTIDS_LOG_EVENT use: the count of UUIDs, and for each its 16 bytes,
// its count of intervals and each interval's start and exclusive end, all
// little-endian.
func (s *GTIDSet) Encode() []byte {
	sids := s.sids()
	out := binary.LittleEndian.AppendUint64(nil, uint64(len(sids)))
	for _, sid := range sids {
		out = append(out, sid[:]...)
		list := s.mysql[sid]
		out = binary.LittleEndian.AppendUint64(out, uint64(len(list)))
		for _, iv := range list {
			out = binary.LittleEndian.AppendUint64(out, uint64(iv.start))
			out = binary.LittleEndian.AppendUint64(out, uint64(iv.end))
		}
	}
	return out
}

// decodeGTIDSet reads the binary form Encode writes.
func decodeGTIDSet(b []byte) (*GTIDSet, bool) {
	r := reader{b: b}
	set := &GTIDSet{mysql: map[[16]byte][]interval{}}
	n := r.u64()
	if n > uint64(len(r.b)/24) {
		return nil, false
	}
	for range n {
		var sid [16]byte
		copy(sid[:], r.take(16))
		count := r.u64()
		if r.bad || count > uint64(len(r.b)/16) {
			return nil, false
		}
		for range count {
			start, end := int64(r.u64()), int64(r.u64())
			if start < 1 || end <= start {
				return nil, false
			}
			set.addInterval(sid, interval{start, end})
		}
	}
	return set, !r.bad
}

func parseUUID(s string) ([16]byte, bool) {
	var sid [16]byte
	s = strings.ReplaceAll(s, "-", "")
	if len(s) != 32 {
		return sid, false
	}
	if _, err := hex.Decode(sid[:], []byte(s)); err != nil {
		return sid, false
	}
	return sid, true
}

func formatUUID(sid [16]byte) string {
	h := hex.EncodeToString(sid[:])
	return h[:8] + "-" + h[8:12] + "-" + h[12:16] + "-" + h[16:20] + "-" + h[20:]
}

func itoa(v int64) string { return strconv.FormatInt(v, 10) }

func containsFold(s, sub string) bool { return strings.Contains(strings.ToLower(s), sub) }
