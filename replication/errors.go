// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import "errors"

// ErrMalformed is a replication message shorter or stranger than the protocol
// allows. A stream that produces one should be ended: a decoder that guessed
// would emit wrong data.
var ErrMalformed = errors.New("caduceus/replication: malformed replication message")

// ErrLSNFormat is text that is not an LSN in the server's "X/Y" notation.
var ErrLSNFormat = errors.New("caduceus/replication: LSN must be two hexadecimal halves separated by '/'")

// ErrUnsupportedMessage is a pgoutput message the Decoder does not decode:
// for Decode, a streamed or two-phase transaction's, which only arrive when
// the stream was started with Streaming or TwoPhase; for DecodeEvent, which
// decodes streamed transactions, a two-phase one's. Decoding them as ordinary
// changes read the transaction id as the relation id and lost every change, so
// the Decoder refuses them; ParseMessage parses them all.
var ErrUnsupportedMessage = errors.New("caduceus/replication: message not decoded here: use DecodeEvent for streamed transactions, ParseMessage for two-phase ones")
