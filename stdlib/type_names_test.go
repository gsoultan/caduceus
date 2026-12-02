// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import "testing"

// A caller that recognises an array by its type name ("_INET") and decodes its
// literal element by element needs the name of the network and time-zone
// types and their arrays, which arrive as text. They used to report "", so an
// inet[] column read as one opaque string.
func TestTypeNamesOfTextTypes(t *testing.T) {
	for oid, want := range map[uint32]string{
		869: "INET", 650: "CIDR", 829: "MACADDR", 774: "MACADDR8", 1266: "TIMETZ",
		1041: "_INET", 651: "_CIDR", 1040: "_MACADDR", 775: "_MACADDR8", 1270: "_TIMETZ",
	} {
		if got := typeNames[oid]; got != want {
			t.Errorf("typeNames[%d] = %q, want %q", oid, got, want)
		}
	}
}
