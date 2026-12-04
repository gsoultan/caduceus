// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "testing"

func TestCDCPositionForm(t *testing.T) {
	for p, gtid := range map[string]bool{
		"binlog.000042:1234":                        false,
		"mysql-bin.000001:4":                        false,
		"3e11fa47-71ca-11e1-9e33-c80aa9429562:1-77": true,
		"0-1-77,1-2-5":                              true,
	} {
		if got := gtidPosition(p); got != gtid {
			t.Errorf("gtidPosition(%q) = %v", p, got)
		}
	}
}

func TestTruncated(t *testing.T) {
	cases := map[string][2]string{
		"TRUNCATE TABLE t":        {"", "t"},
		"truncate `app`.`we.ird`": {"app", "we.ird"},
		"TRUNCATE TABLE `a``b`;":  {"", "a`b"},
		"TRUNCATE app.t":          {"app", "t"},
	}
	for q, want := range cases {
		db, table, ok := truncated(q)
		if !ok || db != want[0] || table != want[1] {
			t.Errorf("truncated(%q) = %q %q %v", q, db, table, ok)
		}
	}
	if _, _, ok := truncated("ALTER TABLE t ADD c INT"); ok {
		t.Error("ALTER read as TRUNCATE")
	}
}

func TestToUnsigned(t *testing.T) {
	if v := toUnsigned(int64(-56), 8); v != uint64(200) {
		t.Errorf("TINYINT: %v", v)
	}
	if v := toUnsigned(int64(-1), 64); v != uint64(1<<64-1) {
		t.Errorf("BIGINT: %v", v)
	}
	if v := toUnsigned(int64(-1), 24); v != uint64(1<<24-1) {
		t.Errorf("MEDIUMINT: %v", v)
	}
}
