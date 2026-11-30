// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// Client and server capability flags.
const (
	clientLongPassword               uint32 = 1 << 0
	clientFoundRows                  uint32 = 1 << 1
	clientLongFlag                   uint32 = 1 << 2
	clientConnectWithDB              uint32 = 1 << 3
	clientLocalFiles                 uint32 = 1 << 7
	clientProtocol41                 uint32 = 1 << 9
	clientSSL                        uint32 = 1 << 11
	clientTransactions               uint32 = 1 << 13
	clientSecureConnection           uint32 = 1 << 15
	clientMultiStatements            uint32 = 1 << 16
	clientMultiResults               uint32 = 1 << 17
	clientPSMultiResults             uint32 = 1 << 18
	clientPluginAuth                 uint32 = 1 << 19
	clientConnectAttrs               uint32 = 1 << 20
	clientPluginAuthLenencClientData uint32 = 1 << 21
	clientDeprecateEOF               uint32 = 1 << 24
)

// Commands.
const (
	comQuit            byte = 0x01
	comInitDB          byte = 0x02
	comQuery           byte = 0x03
	comPing            byte = 0x0e
	comStmtPrepare     byte = 0x16
	comStmtExecute     byte = 0x17
	comStmtClose       byte = 0x19
	comStmtReset       byte = 0x1a
	comResetConnection byte = 0x1f
)

// Packet headers.
const (
	headerOK          byte = 0x00
	headerAuthMore    byte = 0x01
	headerLocalInfile byte = 0xfb
	headerEOF         byte = 0xfe
	headerErr         byte = 0xff
)

// Server status flags.
const (
	statusInTrans          uint16 = 0x0001
	statusAutocommit       uint16 = 0x0002
	statusMoreResultsExist uint16 = 0x0008
	statusCursorExists     uint16 = 0x0040
	statusInTransReadOnly  uint16 = 0x2000
)

// Column types.
const (
	typeDecimal    byte = 0x00
	typeTiny       byte = 0x01
	typeShort      byte = 0x02
	typeLong       byte = 0x03
	typeFloat      byte = 0x04
	typeDouble     byte = 0x05
	typeNull       byte = 0x06
	typeTimestamp  byte = 0x07
	typeLongLong   byte = 0x08
	typeInt24      byte = 0x09
	typeDate       byte = 0x0a
	typeTime       byte = 0x0b
	typeDateTime   byte = 0x0c
	typeYear       byte = 0x0d
	typeNewDate    byte = 0x0e
	typeVarchar    byte = 0x0f
	typeBit        byte = 0x10
	typeVector     byte = 0xf2
	typeJSON       byte = 0xf5
	typeNewDecimal byte = 0xf6
	typeEnum       byte = 0xf7
	typeSet        byte = 0xf8
	typeTinyBlob   byte = 0xf9
	typeMediumBlob byte = 0xfa
	typeLongBlob   byte = 0xfb
	typeBlob       byte = 0xfc
	typeVarString  byte = 0xfd
	typeString     byte = 0xfe
	typeGeometry   byte = 0xff
)

// Column flags.
const (
	flagNotNull  uint16 = 0x0001
	flagUnsigned uint16 = 0x0020
	flagBinary   uint16 = 0x0080
	flagEnum     uint16 = 0x0100
	flagSet      uint16 = 0x0800
)

// binaryCollation is the collation id the server gives a column of bytes, as
// opposed to text.
const binaryCollation = 63

// defaultCollation is utf8mb4_general_ci, which MySQL 5.5.3 and later and every
// MariaDB know.
const defaultCollation = 45

// maxPacketSize is the largest payload one packet carries. A longer payload is
// split into packets of this size and a shorter last one.
const maxPacketSize = 1<<24 - 1
