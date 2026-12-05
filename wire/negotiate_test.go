// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import "testing"

// A NegotiateProtocolVersion that offers the version already in force changes
// nothing, and the login goes on.
//
// It used to fail the login with "a NegotiateProtocolVersion offered protocol
// 3.0, asked for 3.0", which is what Hermod got from a pooler on port 6432
// that sends one whatever it was asked for: the protocol allows the message
// for an unrecognised option as well as for an older version, and a pooler
// that relays the server's own after sending its own sends two. pgx, which
// asks for 3.0, connected through the same pooler.
func TestConnectTakesAnOfferOfTheVersionInForce(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(asked ProtocolVersion) []byte
		extra  string
		want   ProtocolVersion
	}{{
		name:   "3.0 offered to a 3.0 ask",
		answer: func(ProtocolVersion) []byte { return append(negotiation(0), loggedIn(4)...) },
		extra:  "&max_protocol_version=3.0",
		want:   Protocol30,
	}, {
		name: "3.0 offered to the 3.0 asked after a refusal of 3.2",
		answer: func(asked ProtocolVersion) []byte {
			if asked != Protocol30 {
				return refusal("08P01")
			}
			return append(negotiation(0), loggedIn(4)...)
		},
		want: Protocol30,
	}, {
		name: "3.0 offered twice to a 3.2 ask",
		answer: func(ProtocolVersion) []byte {
			return append(append(negotiation(0), negotiation(0)...), loggedIn(4)...)
		},
		want: Protocol30,
	}, {
		name: "3.2 offered to a 3.2 ask, with an option not recognised",
		answer: func(ProtocolVersion) []byte {
			offer := message(MsgNegotiateProtocol, be32bytes(2), be32bytes(1), []byte("_pq_.unknown\x00"))
			return append(offer, loggedIn(32)...)
		},
		want: Protocol32,
	}} {
		t.Run(tc.name, func(t *testing.T) {
			server := newStartupServer(t, func(asked ProtocolVersion, _ int) []byte { return tc.answer(asked) })
			conn, err := Connect(t.Context(), server.config(t, tc.extra))
			if err != nil {
				t.Fatalf("Connect = %v, want a connection", err)
			}
			defer conn.Close(t.Context())
			if conn.ProtocolVersion() != tc.want {
				t.Fatalf("speaks %s, want %s", conn.ProtocolVersion(), tc.want)
			}
		})
	}
}
