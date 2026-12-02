// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"strings"
)

// Exception is an error the server reported. Classify it by Code, never by
// Message.
type Exception struct {
	Code       int32
	Name       string
	Message    string
	StackTrace string
	// Nested is the exception that caused this one, if the server sent it.
	Nested *Exception
}

func (e *Exception) Error() string {
	return fmt.Sprintf("clickhouse: code %d: %s", e.Code, strings.TrimPrefix(e.Message, e.Name+": "))
}

// Unwrap is the nested exception, so that errors.As reaches it.
func (e *Exception) Unwrap() error {
	if e.Nested == nil {
		return nil
	}
	return e.Nested
}

// Exception codes a caller commonly branches on.
const (
	CodeTableAlreadyExists    int32 = 57
	CodeUnknownTable          int32 = 60
	CodeSyntaxError           int32 = 62
	CodeUnknownDatabase       int32 = 81
	CodeTimeoutExceeded       int32 = 159
	CodeTooManyQueries        int32 = 202
	CodeMemoryLimitExceeded   int32 = 241
	CodeQueryWasCancelled     int32 = 394
	CodeAuthenticationFailed  int32 = 516
	CodeUnknownQueryParameter int32 = 456
)
