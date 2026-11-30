// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "encoding/binary"

// allHeaders appends ALL_HEADERS: the transaction descriptor, and the count
// of outstanding requests, which is one.
func (c *Conn) allHeaders(b []byte) []byte {
	b = binary.LittleEndian.AppendUint32(b, 22)
	b = binary.LittleEndian.AppendUint32(b, 18)
	b = binary.LittleEndian.AppendUint16(b, 2)
	b = append(b, c.tx[:]...)
	return binary.LittleEndian.AppendUint32(b, 1)
}

// sendBatch sends sql as a SQL batch, after the BEGIN TRANSACTION of a
// transaction that waits to begin.
func (c *Conn) sendBatch(sql string) error {
	b := c.allHeaders(c.message())
	if c.begin != "" {
		b = appendUCS2(b, c.begin)
		b = append(b, ';', 0, '\n', 0)
		c.sentBegin, c.begin = c.begin, ""
	}
	b = appendUCS2(b, sql)
	return c.send(packetSQLBatch, b)
}

// flushBegin begins a transaction that waits to, on its own: an RPC cannot
// carry it.
func (c *Conn) flushBegin() error {
	if err := c.sendBatch(""); err != nil {
		return err
	}
	c.beginReply()
	_, err := c.drain()
	return err
}

// sendPrepExec prepares s and runs it, binder holding the arguments.
func (c *Conn) sendPrepExec(s *statement) error {
	b := c.rpcStart()
	b = appendProc(b, procPrepExec)
	b = appendParamHeader(b, "", true)
	b = append(b, typeIntN, 4, 0)
	b = appendNVarCharParam(b, s.decl)
	b = appendNVarCharParam(b, s.sql)
	b = append(b, c.binder.params...)
	return c.send(packetRPC, b)
}

// sendExecute runs the prepared s, binder holding the arguments.
func (c *Conn) sendExecute(s *statement) error {
	b := c.rpcStart()
	b = appendProc(b, procExecute)
	b = appendIntParam(b, s.handle)
	b = append(b, c.binder.params...)
	return c.send(packetRPC, b)
}

// sendExecuteSQL runs sql with sp_executesql, preparing nothing.
func (c *Conn) sendExecuteSQL(sql string) error {
	b := c.rpcStart()
	b = appendProc(b, procExecuteSQL)
	b = appendNVarCharParam(b, sql)
	b = appendNVarCharParam(b, string(c.binder.decl))
	b = append(b, c.binder.params...)
	return c.send(packetRPC, b)
}

// rpcStart starts an RPC request, its first calls the sp_unprepare of
// statements the cache has let go of.
func (c *Conn) rpcStart() []byte {
	b := c.allHeaders(c.message())
	for _, h := range c.unprep {
		b = appendProc(b, procUnprepare)
		b = appendIntParam(b, h)
		b = append(b, batchFlag)
	}
	c.unprep = c.unprep[:0]
	return b
}

// batchFlag separates the calls of one RPC request.
const batchFlag byte = 0xff

// appendProc appends the start of a call to a system procedure, by id.
func appendProc(b []byte, id uint16) []byte {
	b = append(b, 0xff, 0xff)
	b = binary.LittleEndian.AppendUint16(b, id)
	return append(b, 0, 0) // option flags
}

// appendParamHeader appends a parameter's name and status.
func appendParamHeader(b []byte, name string, output bool) []byte {
	b = append(b, byte(ucs2Len(name)))
	b = appendUCS2(b, name)
	if output {
		return append(b, 1)
	}
	return append(b, 0)
}

func appendIntParam(b []byte, v int32) []byte {
	b = append(b, 0, 0, typeIntN, 4, 4)
	return binary.LittleEndian.AppendUint32(b, uint32(v))
}

// appendNVarCharParam appends an unnamed nvarchar parameter.
func appendNVarCharParam(b []byte, s string) []byte {
	return appendNVarChar(append(b, 0, 0), s)
}

// collationNone is the collation an nvarchar argument goes with: none, which
// the server reads as the database's.
var collationNone = [5]byte{}

// appendNVarChar appends TYPE_INFO and the value of s as nvarchar(4000), or
// nvarchar(max) when it is longer.
func appendNVarChar(b []byte, s string) []byte {
	n := 2 * ucs2Len(s)
	if n <= 8000 {
		b = append(b, typeNVarChar, 0x40, 0x1f)
		b = append(b, collationNone[:]...)
		b = binary.LittleEndian.AppendUint16(b, uint16(n))
		return appendUCS2(b, s)
	}
	b = append(b, typeNVarChar, 0xff, 0xff)
	b = append(b, collationNone[:]...)
	b = binary.LittleEndian.AppendUint64(b, uint64(n))
	b = binary.LittleEndian.AppendUint32(b, uint32(n))
	b = appendUCS2(b, s)
	return binary.LittleEndian.AppendUint32(b, 0)
}

// queueUnprepare arranges for a handle to be released with the next RPC.
func (c *Conn) queueUnprepare(handle int32) { c.unprep = append(c.unprep, handle) }
