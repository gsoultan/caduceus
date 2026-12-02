// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import "time"

// WALRecord is an XLogData message: one decoded message and where it sits.
//
// Start is a WAL position, but Data is the decoded message, not the WAL: its
// length says nothing about how far the WAL moved, so Start plus len(Data) is
// not a position at all. Confirming it once let the server skip transactions
// that had not been processed. The position to confirm is a Commit's
// TransactionEndLSN, once every change before it is handled; Decoder.CommitEnd
// reports it.
type WALRecord struct {
	// Start is where the record begins in the WAL. For a Commit it is the end of
	// the commit record, the same as the message's TransactionEndLSN.
	Start LSN
	// ServerEnd is the end of the WAL on the server when it was sent.
	ServerEnd LSN
	// ServerTime is the server's clock when it was sent.
	ServerTime time.Time
	// Data is the record itself, aliasing the message it was parsed from.
	Data []byte
}

// ParseXLogData parses a CopyData body whose first byte is XLogData.
func ParseXLogData(body []byte) (WALRecord, error) {
	if len(body) == 0 || body[0] != XLogData {
		return WALRecord{}, ErrMalformed
	}
	r := reader{data: body[1:]}
	record := WALRecord{Start: LSN(r.uint64()), ServerEnd: LSN(r.uint64()), ServerTime: r.timestamp()}
	if r.err != nil || len(r.data) == 0 {
		return WALRecord{}, ErrMalformed
	}
	record.Data = r.data
	return record, nil
}
