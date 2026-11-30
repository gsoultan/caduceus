// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"encoding/binary"
	"fmt"
)

// Error is an error the server reported. Classify it by Code, or by SQLState,
// never by Message, which the server localises.
type Error struct {
	Code     uint16
	SQLState string
	Message  string
}

func (e *Error) Error() string {
	if e.SQLState == "" {
		return fmt.Sprintf("mysql: error %d: %s", e.Code, e.Message)
	}
	return fmt.Sprintf("mysql: error %d (%s): %s", e.Code, e.SQLState, e.Message)
}

// Error codes a caller commonly branches on.
const (
	ErrCodeDuplicateEntry   uint16 = 1062
	ErrCodeNoSuchTable      uint16 = 1146
	ErrCodeLockWaitTimeout  uint16 = 1205
	ErrCodeDeadlock         uint16 = 1213
	ErrCodeQueryInterrupted uint16 = 1317
	ErrCodeAccessDenied     uint16 = 1045
	ErrCodeUnknownStatement uint16 = 1243
	ErrCodeReadOnly         uint16 = 1290
	ErrCodeNeedReprepare    uint16 = 1615
)

// parseError reads an ERR packet, whose first byte is 0xff.
func parseError(p []byte) *Error {
	if len(p) < 3 {
		return &Error{Message: "malformed error packet"}
	}
	e := &Error{Code: binary.LittleEndian.Uint16(p[1:])}
	rest := p[3:]
	if len(rest) >= 6 && rest[0] == '#' {
		e.SQLState, rest = string(rest[1:6]), rest[6:]
	}
	e.Message = string(rest)
	return e
}
