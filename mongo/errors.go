// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"errors"
	"fmt"
	"net"
	"slices"
	"strings"

	"github.com/gsoultan/caduceus/mongo/bson"
)

var (
	// ErrNoDocuments is what SingleResult returns when nothing matched.
	ErrNoDocuments = errors.New("mongo: no documents in result")
	// ErrClientDisconnected is returned after Client.Disconnect.
	ErrClientDisconnected = errors.New("mongo: client is disconnected")
	// ErrInvalidURI wraps a connection string ParseConfig cannot read; it
	// never quotes the string, which may hold a password.
	ErrInvalidURI = errors.New("mongo: invalid connection string")
	// ErrNoServer is returned when no server fit the read preference before
	// ServerSelectionTimeout.
	ErrNoServer = errors.New("mongo: server selection timed out")
	// ErrCursorClosed is returned by a Cursor used after Close.
	ErrCursorClosed = errors.New("mongo: cursor is closed")
	// ErrSessionEnded is returned by a Session used after EndSession.
	ErrSessionEnded = errors.New("mongo: session has ended")
	// ErrNoTransaction is returned for a commit or abort with no transaction.
	ErrNoTransaction = errors.New("mongo: no transaction started")
	// ErrTransactionInProgress is returned by StartTransaction inside one.
	ErrTransactionInProgress = errors.New("mongo: transaction already in progress")
	// ErrNilDocument is returned for a nil document where one is needed.
	ErrNilDocument = errors.New("mongo: document is nil")
	// ErrEmptySlice is returned by InsertMany with nothing to insert.
	ErrEmptySlice = errors.New("mongo: must provide at least one document")
	// ErrUnacknowledgedWrite is returned by a result's counts after a write
	// with w:0, which the server does not answer.
	ErrUnacknowledgedWrite = errors.New("mongo: write was unacknowledged")
)

// The error labels the server, or caduceus, puts on an error.
const (
	LabelTransientTransaction  = "TransientTransactionError"
	LabelUnknownCommitResult   = "UnknownTransactionCommitResult"
	LabelRetryableWrite        = "RetryableWriteError"
	LabelNoWritesPerformed     = "NoWritesPerformed"
	LabelResumableChangeStream = "ResumableChangeStreamError"
)

// CommandError is a command the server refused: {ok: 0}.
type CommandError struct {
	Code     int32
	CodeName string
	Message  string
	Labels   []string
	// Raw is the server's whole reply.
	Raw bson.Raw
}

func (e *CommandError) Error() string {
	if e.CodeName != "" {
		return fmt.Sprintf("mongo: (%s) %s", e.CodeName, e.Message)
	}
	return fmt.Sprintf("mongo: (%d) %s", e.Code, e.Message)
}

// HasLabel reports whether the server labelled the error.
func (e *CommandError) HasLabel(label string) bool { return slices.Contains(e.Labels, label) }

// WriteError is one document's failure in a write.
type WriteError struct {
	// Index is the document's position in what was sent.
	Index   int
	Code    int32
	Message string
	Details bson.Raw
}

func (e WriteError) Error() string { return fmt.Sprintf("(%d) %s", e.Code, e.Message) }

// WriteConcernError is a write that was done but not acknowledged as the
// write concern asked.
type WriteConcernError struct {
	Code     int32
	CodeName string
	Message  string
	Details  bson.Raw
	Labels   []string
}

func (e *WriteConcernError) Error() string {
	return fmt.Sprintf("write concern error (%s): %s", e.CodeName, e.Message)
}

// WriteException is a write some of whose documents failed, or whose write
// concern did.
type WriteException struct {
	WriteErrors       []WriteError
	WriteConcernError *WriteConcernError
	Labels            []string
	// Raw is the server's whole reply.
	Raw bson.Raw
}

func (e *WriteException) Error() string {
	var parts []string
	for _, we := range e.WriteErrors {
		parts = append(parts, we.Error())
	}
	if e.WriteConcernError != nil {
		parts = append(parts, e.WriteConcernError.Error())
	}
	return "mongo: write exception: " + strings.Join(parts, "; ")
}

// HasLabel reports whether the server labelled the error.
func (e *WriteException) HasLabel(label string) bool { return slices.Contains(e.Labels, label) }

// NetworkError is a connection that failed mid-exchange; the connection is
// closed.
type NetworkError struct {
	Address string
	Err     error
	labels  []string
}

func (e *NetworkError) Error() string { return fmt.Sprintf("mongo: %s: %v", e.Address, e.Err) }
func (e *NetworkError) Unwrap() error { return e.Err }

// HasLabel reports whether caduceus labelled the error, as it labels a
// network error inside a transaction transient.
func (e *NetworkError) HasLabel(label string) bool { return slices.Contains(e.labels, label) }

// labeled is any error that carries labels.
type labeled interface{ HasLabel(string) bool }

// HasErrorLabel reports whether err, or an error it wraps, carries label.
func HasErrorLabel(err error, label string) bool {
	var l labeled
	for err != nil {
		if errors.As(err, &l) && l.HasLabel(label) {
			return true
		}
		u := errors.Unwrap(err)
		if u == err {
			break
		}
		err = u
	}
	return false
}

// IsDuplicateKeyError reports whether err is a unique index refusing a
// document: code 11000 or 11001, in a write error or the command's own.
func IsDuplicateKeyError(err error) bool {
	return hasCode(err, 11000, 11001, 12582) || strings.Contains(errorText(err), "E11000 duplicate key")
}

// IsTimeout reports whether err is a deadline: the context's, the socket's,
// or the server's MaxTimeMSExpired (50).
func IsTimeout(err error) bool {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return true
	}
	return hasCode(err, 50) || errors.Is(err, errDeadline)
}

var errDeadline = errors.New("deadline")

// IsNetworkError reports whether err is a connection that failed.
func IsNetworkError(err error) bool {
	var ne *NetworkError
	return errors.As(err, &ne)
}

func errorText(err error) string {
	if err == nil {
		return ""
	}
	return err.Error()
}

func hasCode(err error, codes ...int32) bool {
	var ce *CommandError
	if errors.As(err, &ce) && slices.Contains(codes, ce.Code) {
		return true
	}
	var we *WriteException
	if errors.As(err, &we) {
		for _, e := range we.WriteErrors {
			if slices.Contains(codes, e.Code) {
				return true
			}
		}
		if we.WriteConcernError != nil && slices.Contains(codes, we.WriteConcernError.Code) {
			return true
		}
	}
	return false
}

// The codes the retryable reads and writes specs retry on, and the ones that
// say the server is no longer primary or is shutting down.
var (
	retryableCodes  = []int32{6, 7, 89, 91, 134, 189, 262, 9001, 10107, 11600, 11602, 13435, 13436}
	notPrimaryCodes = []int32{10107, 13435, 13436, 189, 11600, 11602, 91}
)

func isRetryable(err error, write bool) bool {
	if IsNetworkError(err) {
		return true
	}
	if write && HasErrorLabel(err, LabelRetryableWrite) {
		return true
	}
	if !write && hasCode(err, retryableCodes...) {
		return true
	}
	return false
}

func isNotPrimary(err error) bool {
	if hasCode(err, notPrimaryCodes...) {
		return true
	}
	t := errorText(err)
	return strings.Contains(t, "not master") || strings.Contains(t, "not primary") || strings.Contains(t, "node is recovering")
}

// commandError reads {ok: 0} into a CommandError, or a reply with write
// errors into a WriteException; nil when the reply succeeded.
func commandError(r bson.Raw) error {
	ok, _ := r.Lookup("ok").Bool()
	if !ok {
		e := &CommandError{Raw: r, Labels: labels(r)}
		if c, found := r.Lookup("code").Int(); found {
			e.Code = int32(c)
		}
		e.CodeName, _ = r.Lookup("codeName").StringValue()
		e.Message, _ = r.Lookup("errmsg").StringValue()
		if e.Message == "" {
			e.Message = "command failed"
		}
		return e
	}
	var we WriteException
	if arr, ok := r.Lookup("writeErrors").Document(); ok {
		elems, _ := arr.Elements()
		for _, el := range elems {
			doc, _ := el.Value.Document()
			w := WriteError{}
			if i, ok := doc.Lookup("index").Int(); ok {
				w.Index = int(i)
			}
			if c, ok := doc.Lookup("code").Int(); ok {
				w.Code = int32(c)
			}
			w.Message, _ = doc.Lookup("errmsg").StringValue()
			w.Details, _ = doc.Lookup("errInfo").Document()
			we.WriteErrors = append(we.WriteErrors, w)
		}
	}
	if doc, ok := r.Lookup("writeConcernError").Document(); ok {
		wce := &WriteConcernError{Labels: labels(doc)}
		if c, ok := doc.Lookup("code").Int(); ok {
			wce.Code = int32(c)
		}
		wce.CodeName, _ = doc.Lookup("codeName").StringValue()
		wce.Message, _ = doc.Lookup("errmsg").StringValue()
		wce.Details, _ = doc.Lookup("errInfo").Document()
		we.WriteConcernError = wce
	}
	if we.WriteErrors == nil && we.WriteConcernError == nil {
		return nil
	}
	we.Raw = r
	we.Labels = labels(r)
	if we.WriteConcernError != nil {
		we.Labels = append(we.Labels, we.WriteConcernError.Labels...)
	}
	return &we
}

func labels(r bson.Raw) []string {
	arr, ok := r.Lookup("errorLabels").Document()
	if !ok {
		return nil
	}
	elems, _ := arr.Elements()
	var out []string
	for _, el := range elems {
		if s, ok := el.Value.StringValue(); ok {
			out = append(out, s)
		}
	}
	return out
}
