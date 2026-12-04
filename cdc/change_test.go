// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cdc

import "testing"

func TestOpString(t *testing.T) {
	want := map[Op]string{Insert: "INSERT", Update: "UPDATE", Delete: "DELETE", Replace: "REPLACE", Truncate: "TRUNCATE", DDL: "DDL", 0: "UNKNOWN"}
	for op, s := range want {
		if got := op.String(); got != s {
			t.Errorf("Op(%d).String() = %q, want %q", op, got, s)
		}
	}
}
