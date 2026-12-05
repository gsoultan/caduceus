// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

// Encryption says how much of a connection TLS covers.
type Encryption int

const (
	// EncryptLogin covers the login alone, so the password never crosses the
	// network in the clear, and leaves the rest of the session plain. It is
	// what an unset Encrypt means, as for go-mssqldb's encrypt=false.
	// Every statement, argument and result after the login can be read on
	// the way: across a network not wholly trusted, use EncryptOn with the
	// server's certificate verified.
	EncryptLogin Encryption = iota
	// EncryptOn covers the whole session.
	EncryptOn
	// EncryptOff asks for no TLS at all. A server that requires encryption
	// refuses it; one that does not sends the login, password included, in
	// the clear.
	EncryptOff
)

// Prelogin ENCRYPTION values.
const (
	encryptOff    byte = 0
	encryptOn     byte = 1
	encryptNotSup byte = 2
	encryptReq    byte = 3
)
