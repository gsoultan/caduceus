// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import (
	"reflect"
	"strings"
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	cases := []struct {
		in   string
		want Config
	}{
		{"mysql://app:s%40cret@db:3307/shop?tls=verify-full&timeout=3s",
			Config{Network: "tcp", Address: "db:3307", User: "app", Password: "s@cret", Database: "shop", TLSMode: TLSVerifyFull, DialTimeout: 3 * time.Second}},
		{"mysql://app@db/shop", Config{Network: "tcp", Address: "db:3306", User: "app", Database: "shop"}},
		{"mariadb://[::1]/x", Config{Network: "tcp", Address: "[::1]:3306", Database: "x"}},
		{"app:pw@tcp(10.0.0.1:3306)/shop?parseTime=true&tls=false",
			Config{Network: "tcp", Address: "10.0.0.1:3306", User: "app", Password: "pw", Database: "shop", TLSMode: TLSDisabled}},
		{"app:p:w@d@tcp(db)/shop", Config{Network: "tcp", Address: "db:3306", User: "app", Password: "p:w@d", Database: "shop"}},
		{"root@unix(/run/mysqld/mysqld.sock)/", Config{Network: "unix", Address: "/run/mysqld/mysqld.sock", User: "root"}},
		{"/shop?multiStatements=true&clientFoundRows=1&statementCacheCapacity=-1&collation=utf8mb4_bin",
			Config{Network: "tcp", Address: "127.0.0.1:3306", Database: "shop", MultiStatements: true, FoundRows: true, StatementCacheCapacity: -1, Collation: 46}},
		{"/x?tls=skip-verify&allowPublicKeyRetrieval=true&allowCleartextPasswords=true",
			Config{Network: "tcp", Address: "127.0.0.1:3306", Database: "x", TLSMode: TLSRequired, AllowPublicKeyRetrieval: true, AllowCleartextPasswords: true}},
	}
	for _, tc := range cases {
		got, err := ParseConfig(tc.in)
		if err != nil {
			t.Errorf("%s: %v", tc.in, err)
			continue
		}
		got.Params = nil
		if !reflect.DeepEqual(*got, tc.want) {
			t.Errorf("%s:\n got %+v\nwant %+v", tc.in, *got, tc.want)
		}
	}
}

func TestParseConfigParams(t *testing.T) {
	got, err := ParseConfig("/x?sql_mode=%27ANSI%27&loc=UTC&interpolateParams=true")
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Params) != 1 || got.Params["sql_mode"] != "'ANSI'" || got.Location != time.UTC {
		t.Fatalf("got %+v", got)
	}
}

// TestParseConfigErrorsHideThePassword: a connection string that does not
// parse must not have its password copied into the error, which a caller is
// likely to log.
func TestParseConfigErrorsHideThePassword(t *testing.T) {
	for _, in := range []string{
		"mysql://u:hunter2@db:3306/x?tls=bogus",
		"u:hunter2@tcp(db:3306)/x?timeout=never",
		"u:hunter2@bogus(db)/x",
		"mysql://u:hunter2@db:3306/x?%zz",
		"u:hunter2@tcp(db:3306)",
	} {
		_, err := ParseConfig(in)
		if err == nil {
			t.Errorf("%s: no error", in)
			continue
		}
		if strings.Contains(err.Error(), "hunter2") {
			t.Errorf("%s: the error shows the password: %v", in, err)
		}
	}
}

func TestConfigCopy(t *testing.T) {
	c, _ := ParseConfig("/x?a=1")
	d := c.Copy()
	d.Params["a"] = "2"
	if c.Params["a"] != "1" {
		t.Fatal("Copy shares Params")
	}
}

func FuzzParseConfig(f *testing.F) {
	for _, s := range []string{"mysql://u:p@h:1/d?tls=true", "u:p@tcp(h:1)/d?a=b", "u@unix(/s)/d", "/"} {
		f.Add(s)
	}
	f.Fuzz(func(t *testing.T, s string) {
		config, err := ParseConfig(s)
		if err == nil && config == nil {
			t.Fatal("nil config without an error")
		}
	})
}
