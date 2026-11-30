// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

// Packet types.
const (
	packetSQLBatch    byte = 0x01
	packetRPC         byte = 0x03
	packetReply       byte = 0x04
	packetAttention   byte = 0x06
	packetTransaction byte = 0x0e
	packetLogin7      byte = 0x10
	packetPrelogin    byte = 0x12
)

// statusEOM marks the last packet of a message.
const statusEOM byte = 0x01

// statusResetConnection, on a request's first packet, has the server reset
// the session before running it.
const statusResetConnection byte = 0x08

// headerSize is the size of a packet header.
const headerSize = 8

// tdsVersion is TDS 7.4, SQL Server 2012 and later.
const tdsVersion uint32 = 0x74000004

// Tokens.
const (
	tokenReturnStatus  byte = 0x79
	tokenColMetadata   byte = 0x81
	tokenOrder         byte = 0xa9
	tokenError         byte = 0xaa
	tokenInfo          byte = 0xab
	tokenReturnValue   byte = 0xac
	tokenLoginAck      byte = 0xad
	tokenFeatureExtAck byte = 0xae
	tokenRow           byte = 0xd1
	tokenNBCRow        byte = 0xd2
	tokenEnvChange     byte = 0xe3
	tokenSSPI          byte = 0xed
	tokenFedAuthInfo   byte = 0xee
	tokenDone          byte = 0xfd
	tokenDoneProc      byte = 0xfe
	tokenDoneInProc    byte = 0xff
	tokenTabName       byte = 0xa4
	tokenColInfo       byte = 0xa5
	tokenAltMetadata   byte = 0x88
	tokenAltRow        byte = 0xd3
)

// DONE status bits.
const (
	doneMore     uint16 = 0x0001
	doneError    uint16 = 0x0002
	doneInXact   uint16 = 0x0004
	doneCount    uint16 = 0x0010
	doneAttn     uint16 = 0x0020
	doneSrvError uint16 = 0x0100
)

// ENVCHANGE types.
const (
	envDatabase     byte = 1
	envLanguage     byte = 2
	envPacketSize   byte = 4
	envSQLCollation byte = 7
	envBeginTran    byte = 8
	envCommitTran   byte = 9
	envRollbackTran byte = 10
	envDefectTran   byte = 12
	envResetAck     byte = 18
	envRouting      byte = 20
)

// Stored procedures RPC names by id.
const (
	procExecuteSQL uint16 = 10
	procPrepare    uint16 = 11
	procExecute    uint16 = 12
	procPrepExec   uint16 = 13
	procUnprepare  uint16 = 15
)

// Data types.
const (
	typeNull         byte = 0x1f
	typeImage        byte = 0x22
	typeText         byte = 0x23
	typeGUID         byte = 0x24
	typeVarBinary    byte = 0x25
	typeIntN         byte = 0x26
	typeVarChar      byte = 0x27
	typeDateN        byte = 0x28
	typeTimeN        byte = 0x29
	typeDateTime2N   byte = 0x2a
	typeDateTimeOffN byte = 0x2b
	typeBinary       byte = 0x2d
	typeChar         byte = 0x2f
	typeInt1         byte = 0x30
	typeBit          byte = 0x32
	typeInt2         byte = 0x34
	typeDecimal      byte = 0x37
	typeInt4         byte = 0x38
	typeDateTim4     byte = 0x3a
	typeFlt4         byte = 0x3b
	typeMoney        byte = 0x3c
	typeDateTime     byte = 0x3d
	typeFlt8         byte = 0x3e
	typeNumeric      byte = 0x3f
	typeVariant      byte = 0x62
	typeNText        byte = 0x63
	typeBitN         byte = 0x68
	typeDecimalN     byte = 0x6a
	typeNumericN     byte = 0x6c
	typeFltN         byte = 0x6d
	typeMoneyN       byte = 0x6e
	typeDateTimeN    byte = 0x6f
	typeMoney4       byte = 0x7a
	typeInt8         byte = 0x7f
	typeBigVarBinary byte = 0xa5
	typeBigVarChar   byte = 0xa7
	typeBigBinary    byte = 0xad
	typeBigChar      byte = 0xaf
	typeNVarChar     byte = 0xe7
	typeNChar        byte = 0xef
	typeXML          byte = 0xf1
	typeUDT          byte = 0xf0
)

// plpNull and plpUnknown are the PLP lengths of NULL and of a value sent in
// chunks without its total length.
const (
	plpNull    uint64 = 0xffffffffffffffff
	plpUnknown uint64 = 0xfffffffffffffffe
)
