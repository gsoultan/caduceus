// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"fmt"
	"strconv"
)

// violation is ErrProtocol, saying what the server did that the protocol
// does not allow there. A bare "protocol violation" left whoever read it no
// way to tell a pooler that sent a message out of place from one whose cancel
// key was the wrong length.
func violation(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{ErrProtocol}, args...)...)
}

// backendMessages names the messages a server sends, by their first byte.
var backendMessages = map[byte]string{
	MsgAuthentication:       "Authentication",
	MsgBackendKeyData:       "BackendKeyData",
	MsgBindComplete:         "BindComplete",
	MsgCloseComplete:        "CloseComplete",
	MsgCommandComplete:      "CommandComplete",
	MsgCopyBothResponse:     "CopyBothResponse",
	MsgCopyData:             "CopyData",
	MsgCopyDone:             "CopyDone",
	MsgCopyInResponse:       "CopyInResponse",
	MsgCopyOutResponse:      "CopyOutResponse",
	MsgDataRow:              "DataRow",
	MsgEmptyQueryResponse:   "EmptyQueryResponse",
	MsgErrorResponse:        "ErrorResponse",
	MsgNegotiateProtocol:    "NegotiateProtocolVersion",
	MsgNoData:               "NoData",
	MsgNoticeResponse:       "NoticeResponse",
	MsgNotification:         "NotificationResponse",
	MsgParameterDescription: "ParameterDescription",
	MsgParameterStatus:      "ParameterStatus",
	MsgParseComplete:        "ParseComplete",
	MsgPortalSuspended:      "PortalSuspended",
	MsgReadyForQuery:        "ReadyForQuery",
	MsgRowDescription:       "RowDescription",
}

// messageName is a message's name and its byte, such as CommandComplete
// ('C'), or that no message has that byte.
func messageName(kind byte) string {
	name, ok := backendMessages[kind]
	if !ok {
		name = "an unknown message"
	}
	return name + " (" + strconv.QuoteRune(rune(kind)) + ")"
}
