// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package oracle

import (
	"encoding/binary"
	"errors"
	"fmt"
)

// Advanced Networking Option negotiation. The driver offers no native
// encryption or checksums (TLS is the way to encrypt), and no external
// authentication; a server that requires native encryption refuses it.

const (
	anoMagic   = 0xdeadbeef
	anoVersion = 0xb200200
)

func (t *transport) anoHeader(length, services int) {
	t.putU32(anoMagic)
	t.putU16(uint16(length))
	t.putU32(anoVersion)
	t.putU16(uint16(services))
	t.putBytes(0)
}

func (t *transport) anoServiceHeader(service, subpackets int) {
	t.putU16(uint16(service))
	t.putU16(uint16(subpackets))
	t.putU32(0)
}

func (t *transport) anoSub(typ int, data []byte) {
	t.putU16(uint16(len(data)))
	t.putU16(uint16(typ))
	t.putBytes(data...)
}

func u16be(v int) []byte { return binary.BigEndian.AppendUint16(nil, uint16(v)) }
func u32be(v int) []byte { return binary.BigEndian.AppendUint32(nil, uint32(v)) }

// ano runs the advanced negotiation.
func (t *transport) ano() error {
	t.begin()
	// supervisor 50, authentication 28, encryption 26, integrity 21
	t.anoHeader(13+50+28+26+21, 4)
	// Supervisor: version, connection id, the services in use.
	t.anoServiceHeader(4, 3)
	t.anoSub(5, u32be(anoVersion))
	t.anoSub(1, []byte{0, 0, 16, 28, 102, 236, 40, 234})
	arr := u32be(anoMagic)
	arr = append(arr, u16be(3)...)
	arr = append(arr, u32be(4)...)
	for _, s := range []int{4, 1, 2, 3} {
		arr = append(arr, u16be(s)...)
	}
	t.anoSub(1, arr)
	// Authentication: none offered.
	t.anoServiceHeader(1, 3)
	t.anoSub(5, u32be(anoVersion))
	t.anoSub(3, u16be(0xe0e1))
	t.anoSub(6, u16be(0xfcff))
	// Encryption and integrity: the null algorithm alone.
	t.anoServiceHeader(2, 3)
	t.anoSub(5, u32be(anoVersion))
	t.anoSub(1, []byte{0})
	t.anoSub(2, []byte{1})
	t.anoServiceHeader(3, 2)
	t.anoSub(5, u32be(anoVersion))
	t.anoSub(1, []byte{0})
	if err := t.send(); err != nil {
		return err
	}

	magic, err := t.u32()
	if err != nil {
		return err
	}
	if magic != anoMagic {
		return errors.New("oracle: advanced negotiation: bad reply")
	}
	if _, err := t.take(2 + 4); err != nil {
		return err
	}
	count, err := t.u16()
	if err != nil {
		return err
	}
	if _, err := t.byte(); err != nil {
		return err
	}
	for range count {
		service, err := t.u16()
		if err != nil {
			return err
		}
		subs, err := t.u16()
		if err != nil {
			return err
		}
		code, err := t.u32()
		if err != nil {
			return err
		}
		if code != 0 {
			return &Error{Code: int(code), Message: "advanced negotiation refused"}
		}
		for i := range int(subs) {
			n, err := t.u16()
			if err != nil {
				return err
			}
			if _, err := t.u16(); err != nil {
				return err
			}
			data, err := t.take(int(n))
			if err != nil {
				return err
			}
			switch {
			case service == 2 && i == 1 && len(data) == 1 && data[0] != 0:
				return errors.New("oracle: the server requires native network encryption, which the driver does not offer; use TLS")
			case service == 3 && i == 1 && len(data) == 1 && data[0] != 0:
				return errors.New("oracle: the server requires native data integrity checks, which the driver does not offer; use TLS")
			case service == 1 && i == 1 && len(data) == 2 && binary.BigEndian.Uint16(data) == 0xfaff:
				return errors.New("oracle: the server asks for external authentication, which the driver does not offer")
			}
		}
	}
	return nil
}

// clientTZVersion is the time zone file version the client claims.
const clientTZVersion = 0x20

// negotiation is what the server said of itself.
type negotiation struct {
	charset      int
	ncharset     int
	flags        byte
	compileCaps  []byte
	runtimeCaps  []byte
	serverBanner string
	// serverTZVersion is the server's time zone file version; when it is
	// not the client's, zoned timestamps are sent in local time.
	serverTZVersion int
}

// protocol sends the protocol negotiation and reads the server's charsets
// and capabilities.
func (t *transport) protocol() (*negotiation, error) {
	t.begin()
	t.putBytes(1, 6, 0)
	t.putBytes([]byte("caduceus\x00")...)
	if err := t.send(); err != nil {
		return nil, err
	}
	msg, err := t.byte()
	if err != nil {
		return nil, err
	}
	if msg != 1 {
		return nil, fmt.Errorf("oracle: protocol negotiation: message %d", msg)
	}
	version, err := t.byte()
	if err != nil {
		return nil, err
	}
	if version < 6 {
		return nil, fmt.Errorf("oracle: protocol version %d is too old; Oracle 8.1 or later is needed", version)
	}
	if _, err := t.byte(); err != nil {
		return nil, err
	}
	n := &negotiation{}
	if n.serverBanner, err = t.cstring(50); err != nil {
		return nil, err
	}
	b, err := t.take(2)
	if err != nil {
		return nil, err
	}
	n.charset = int(binary.LittleEndian.Uint16(b))
	if n.flags, err = t.byte(); err != nil {
		return nil, err
	}
	b, err = t.take(2)
	if err != nil {
		return nil, err
	}
	if elems := int(binary.LittleEndian.Uint16(b)); elems > 0 {
		if _, err := t.take(elems * 5); err != nil {
			return nil, err
		}
	}
	size, err := t.u16()
	if err != nil {
		return nil, err
	}
	fdo, err := t.take(int(size))
	if err != nil {
		return nil, err
	}
	if len(fdo) < 7 {
		return nil, errMalformed
	}
	at := 6 + int(fdo[5]) + int(fdo[6])
	if len(fdo) < at+5 {
		return nil, errMalformed
	}
	n.ncharset = int(binary.BigEndian.Uint16(fdo[at+3:]))
	c, err := t.byte()
	if err != nil {
		return nil, err
	}
	if n.compileCaps, err = t.take(int(c)); err != nil {
		return nil, err
	}
	n.compileCaps = append([]byte(nil), n.compileCaps...)
	if c, err = t.byte(); err != nil {
		return nil, err
	}
	if n.runtimeCaps, err = t.take(int(c)); err != nil {
		return nil, err
	}
	n.runtimeCaps = append([]byte(nil), n.runtimeCaps...)
	if len(n.compileCaps) < 8 {
		return nil, errMalformed
	}
	caps := n.compileCaps
	t.eos = len(caps) > 15 && caps[15]&1 != 0
	t.fsap = len(caps) > 16 && caps[16]&1 != 0
	if len(caps) > 37 && caps[37]&32 != 0 {
		t.bigChunks = true
	}
	n.flags |= 2
	return n, nil
}

// dataTypes sends the data type negotiation and settles the TTC version.
func (t *transport) dataTypes(n *negotiation) error {
	compile := []byte{
		6, 1, 0, 0, 106, 1, 1, 11,
		1, 1, 1, 1, 1, 1, 0, 41,
		144, 3, 7, 3, 0, 1, 0, 235,
		1, 0, 5, 1, 0, 0, 0, 24,
		0, 0, 7, 32, 2, 58, 0, 0,
		5, 0, 0, 0, 8,
	}
	runtime := []byte{2, 1, 0, 0, 0, 0, 0}
	sc, sr := n.compileCaps, n.runtimeCaps
	if len(sc) <= 27 || sc[27] == 0 {
		compile[27] = 0
	}
	if sc[7] < 7 {
		compile[36] = 0
	}
	if len(sr) < 2 || sr[1]&1 != 1 {
		runtime[1] = 0
	}
	if len(sr) > 6 {
		if sr[6]&4 == 4 {
			runtime[6] |= 4
		}
		if sr[6]&2 == 2 {
			runtime[6] |= 2
		}
	}
	if len(sc) <= 37 || sc[37]&2 != 2 {
		compile[37] = 0
		compile[1] = 0
	}
	reps := typeReps[:]
	switch {
	case sc[7] >= 8:
	case sc[7] >= 7:
		reps = reps[:typeReps1200]
	default:
		reps = reps[:typeReps1100]
	}

	t.begin()
	t.putBytes(2)
	t.out = binary.LittleEndian.AppendUint16(t.out, uint16(n.charset))
	t.out = binary.LittleEndian.AppendUint16(t.out, uint16(n.charset))
	t.putBytes(n.flags, byte(len(compile)))
	t.putBytes(compile...)
	t.putBytes(byte(len(runtime)))
	t.putBytes(runtime...)
	if runtime[1]&1 == 1 {
		// The client's time zone: UTC.
		t.putBytes(128, 0, 0, 0, 60, 60, 60, 128, 0, 0, 0)
		if compile[37]&2 == 2 {
			t.putU32(clientTZVersion)
		}
	}
	t.out = binary.LittleEndian.AppendUint16(t.out, uint16(n.ncharset))
	wide := compile[27] != 0
	put := func(v uint16) {
		if wide {
			t.putU16(v)
		} else {
			t.putBytes(byte(v))
		}
	}
	for _, r := range reps {
		put(r.dty)
		put(r.ndty)
		if r.ndty != 0 {
			put(r.rep)
			put(0)
		}
	}
	put(0)
	if err := t.send(); err != nil {
		return err
	}

	msg, err := t.byte()
	if err != nil {
		return err
	}
	if msg != 2 {
		return fmt.Errorf("oracle: data type negotiation: message %d", msg)
	}
	if runtime[1] == 1 {
		if _, err := t.take(11); err != nil {
			return err
		}
		if compile[37]&2 == 2 {
			v, err := t.u32()
			if err != nil {
				return err
			}
			n.serverTZVersion = int(v)
		}
	}
	// The server's own list, which ends with a zero type.
	level := 0
	for {
		var v uint16
		if wide {
			if v, err = t.u16(); err != nil {
				return err
			}
		} else {
			b, err := t.byte()
			if err != nil {
				return err
			}
			v = uint16(b)
		}
		switch {
		case v == 0 && level == 0:
			t.ttcVersion = min(compile[7], sc[7])
			return nil
		case v == 0 && level == 1:
			level = 0
		case level == 3:
			level = 0
		default:
			level++
		}
	}
}
