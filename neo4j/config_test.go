// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("neo4j+s://ad%40min:p%3Ass@db.example.com/movies?connect_timeout=5&fetch_size=-1&region=eu&pool_max_conns=4")
	if err != nil {
		t.Fatal(err)
	}
	if c.Address != "db.example.com:7687" || c.User != "ad@min" || c.Password != "p:ss" || c.Database != "movies" {
		t.Errorf("config = %+v", c)
	}
	if c.TLS == nil || c.TLS.InsecureSkipVerify || c.TLS.ServerName != "db.example.com" {
		t.Errorf("TLS = %+v", c.TLS)
	}
	if c.ConnectTimeout != 5*time.Second || c.fetchSize() != -1 || c.Routing["region"] != "eu" || c.Routing["address"] != "db.example.com:7687" {
		t.Errorf("options = %+v", c)
	}
	if _, ok := c.Routing["pool_max_conns"]; ok {
		t.Error("a pool option went into the routing context")
	}
	pc, err := ParsePoolConfig("bolt://[::1]:7000?pool_max_conns=4")
	if err != nil || pc.MaxConns != 4 || pc.ConnConfig.Address != "[::1]:7000" || pc.ConnConfig.Routing != nil {
		t.Errorf("pool config = %+v, %v", pc, err)
	}
	if c, _ := ParseConfig("bolt+ssc://h"); c.TLS == nil || !c.TLS.InsecureSkipVerify {
		t.Error("bolt+ssc does not accept a self-signed certificate")
	}
	for _, bad := range []string{"", "http://h", "bolt://", "bolt://h:0", "bolt://h:x", "bolt://h?region=eu", "bolt://h?fetch_size=0", "bolt://h?connect_timeout=-1", "neo4j://h?address=x", "bolt://a,b", "bolt://u:%zz@h"} {
		if _, err := ParseConfig(bad); !errors.Is(err, ErrInvalidConnString) {
			t.Errorf("%q = %v", bad, err)
		}
	}
	if _, err := ParseConfig("bolt://u:s3cret%zz@h"); err == nil || strings.Contains(err.Error(), "s3cret") {
		t.Errorf("the error quotes the password: %v", err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("neo4j://u:p@h:1/db?region=x")
	f.Add("bolt+s://[::1]")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err == nil && c.Address == "" {
			t.Fatal("no address")
		}
	})
}
