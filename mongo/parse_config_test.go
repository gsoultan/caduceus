// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("mongodb://us%40er:p%3Ass@a.example:27018,b.example/shop?replicaSet=rs0&readPreference=secondaryPreferred&readPreferenceTags=dc:ny,rack:1&readPreferenceTags=&w=majority&wtimeoutMS=500&journal=true&retryWrites=false&appName=app&compressors=snappy,zlib&maxPoolSize=7&serverSelectionTimeoutMS=1500&authMechanism=SCRAM-SHA-256")
	if err != nil {
		t.Fatal(err)
	}
	if strings.Join(c.Hosts, ",") != "a.example:27018,b.example:27017" || c.ReplicaSet != "rs0" {
		t.Errorf("hosts %v set %q", c.Hosts, c.ReplicaSet)
	}
	if c.Auth.Username != "us@er" || c.Auth.Password != "p:ss" || c.Auth.Source != "shop" || c.Auth.Mechanism != "SCRAM-SHA-256" {
		t.Errorf("auth %+v", c.Auth)
	}
	if c.ReadPreference.Mode != SecondaryPreferred || len(c.ReadPreference.TagSets) != 2 || c.ReadPreference.TagSets[0]["rack"] != "1" {
		t.Errorf("read preference %+v", c.ReadPreference)
	}
	if c.WriteConcern.W != "majority" || c.WriteConcern.WTimeout != 500*time.Millisecond || !*c.WriteConcern.Journal {
		t.Errorf("write concern %+v", c.WriteConcern)
	}
	if c.RetryWrites || !c.RetryReads || c.AppName != "app" || c.MaxPoolSize != 7 || c.ServerSelectionTimeout != 1500*time.Millisecond {
		t.Errorf("options %+v", c)
	}
	if strings.Join(c.Compressors, ",") != "zlib" {
		t.Errorf("compressors %v", c.Compressors)
	}
}

func TestParseConfigDefaults(t *testing.T) {
	c, err := ParseConfig("mongodb://u:p@localhost")
	if err != nil {
		t.Fatal(err)
	}
	if c.Auth.Source != "admin" || c.Hosts[0] != "localhost:27017" || !c.RetryWrites || !c.RetryReads || c.TLS != nil {
		t.Errorf("%+v %+v", c, c.Auth)
	}
	c, err = ParseConfig("mongodb+srv://u:p@cluster0.example.net/?authMechanism=PLAIN")
	if err != nil {
		t.Fatal(err)
	}
	if c.srvHost != "cluster0.example.net" || c.TLS == nil || c.Auth.Source != "$external" {
		t.Errorf("srv: %+v", c)
	}
	c, err = ParseConfig("mongodb+srv://cluster0.example.net/?tls=false")
	if err != nil || c.TLS != nil {
		t.Errorf("tls=false on srv: %v %v", c.TLS, err)
	}
}

func TestParseConfigRefuses(t *testing.T) {
	for _, uri := range []string{
		"postgres://x",
		"mongodb://",
		"mongodb://h/?unknownOption=1",
		"mongodb://h/?authMechanism=GSSAPI",
		"mongodb://h/?readPreference=fastest",
		"mongodb://h/?maxStalenessSeconds=10",
		"mongodb://a,b/?directConnection=true",
		"mongodb+srv://a.example:27017",
		"mongodb+srv://a,b.example",
		"mongodb://u:p:x@h",
		"mongodb://h/?loadBalanced=true",
		"mongodb://h/?retryWrites=maybe",
	} {
		if _, err := ParseConfig(uri); !errors.Is(err, ErrInvalidURI) {
			t.Errorf("ParseConfig(%q) = %v", uri, err)
		}
	}
}

func TestParseConfigNeverQuotesPassword(t *testing.T) {
	_, err := ParseConfig("mongodb://user:hunter2@h/?bogus=1")
	if err == nil || strings.Contains(err.Error(), "hunter2") {
		t.Fatalf("error %v", err)
	}
}

func FuzzParseConfig(f *testing.F) {
	f.Add("mongodb://u:p@a:1,b/db?replicaSet=rs&w=2&readPreferenceTags=a:b")
	f.Add("mongodb+srv://c.example.net/?tls=true")
	f.Fuzz(func(t *testing.T, s string) {
		c, err := ParseConfig(s)
		if err == nil {
			_ = c.Copy()
		}
	})
}
