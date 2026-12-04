// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package elastic

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
)

// ErrResponseTooLarge is a response body past Config.MaxResponseSize.
var ErrResponseTooLarge = errors.New("elastic: response too large")

// Error is a response with a status other than 2xx: the cluster's error
// type, such as index_not_found_exception, and reason.
type Error struct {
	Status int
	Type   string
	Reason string
	// RootCause is the first of the root causes the cluster gave, where it
	// gave one that differs from the error itself.
	RootCause string
	// Body is the response as it came, for what the fields above leave out.
	Body json.RawMessage
}

func (e *Error) Error() string {
	switch {
	case e.Type != "" && e.RootCause != "":
		return fmt.Sprintf("elastic: %d %s: %s (root cause: %s)", e.Status, e.Type, e.Reason, e.RootCause)
	case e.Type != "":
		return fmt.Sprintf("elastic: %d %s: %s", e.Status, e.Type, e.Reason)
	}
	return fmt.Sprintf("elastic: %d %s", e.Status, http.StatusText(e.Status))
}

// IsNotFound reports whether err is a 404: a missing index or document.
func IsNotFound(err error) bool { return hasStatus(err, http.StatusNotFound) }

// IsConflict reports whether err is a 409: a version conflict, or a
// document that already exists.
func IsConflict(err error) bool { return hasStatus(err, http.StatusConflict) }

func hasStatus(err error, status int) bool {
	var e *Error
	return errors.As(err, &e) && e.Status == status
}

// errorBody is the error the cluster sends: an object, or for some APIs a
// string.
type errorBody struct {
	Type      string `json:"type"`
	Reason    string `json:"reason"`
	RootCause []struct {
		Type   string `json:"type"`
		Reason string `json:"reason"`
	} `json:"root_cause"`
}

func (b *errorBody) UnmarshalJSON(data []byte) error {
	var s string
	if json.Unmarshal(data, &s) == nil {
		b.Reason = s
		return nil
	}
	type plain errorBody
	return json.Unmarshal(data, (*plain)(b))
}

func parseError(status int, body []byte) *Error {
	e := &Error{Status: status, Body: body}
	var envelope struct {
		Error errorBody `json:"error"`
	}
	if json.Unmarshal(body, &envelope) == nil {
		e.Type, e.Reason = envelope.Error.Type, envelope.Error.Reason
		if rc := envelope.Error.RootCause; len(rc) > 0 && (rc[0].Type != e.Type || rc[0].Reason != e.Reason) {
			e.RootCause = rc[0].Type + ": " + rc[0].Reason
		}
	}
	return e
}

// ConnError is a request that did not get an answer from a node.
type ConnError struct {
	Address string
	Err     error
}

func (e *ConnError) Error() string { return "elastic: node " + e.Address + ": " + e.Err.Error() }

func (e *ConnError) Unwrap() error { return e.Err }

func asError(err error, target **Error) bool { return errors.As(err, target) }
