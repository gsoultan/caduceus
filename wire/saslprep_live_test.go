// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"context"
	"os"
	"strings"
	"testing"
)

// A password SASLprep rewrites logs in as typed, and as what it normalizes
// to, as with psql. Before, the client hashed it as typed while the server
// had hashed it prepared, and the login was refused.
func TestLiveSASLprepPassword(t *testing.T) {
	conn := liveConn(t)
	if os.Getenv("DATABASE_URL_SCRAM") == "" {
		t.Skip("DATABASE_URL_SCRAM not set")
	}
	scram, err := ParseConfig(os.Getenv("DATABASE_URL_SCRAM"))
	if err != nil {
		t.Fatal(err)
	}
	ctx := t.Context()
	typed := "ｐａｓｓ\u00adword"
	setPassword(t, conn, scram.User, typed)
	t.Cleanup(func() { setPassword(t, conn, scram.User, scram.Password) })
	for _, password := range []string{typed, "password"} {
		login := *scram
		login.Password = password
		other, err := Connect(ctx, &login)
		if err != nil {
			t.Errorf("login with %+q: %v", password, err)
			continue
		}
		_ = other.Close(ctx)
	}
	login := *scram
	login.Password = "passwore"
	if other, err := Connect(ctx, &login); err == nil {
		_ = other.Close(ctx)
		t.Fatal("a wrong password logged in: the server is not checking it")
	}
}

func setPassword(t *testing.T, conn *Conn, role, password string) {
	t.Helper()
	sql := "SET password_encryption = 'scram-sha-256'; ALTER ROLE " + quoteIdent(role) + " PASSWORD " + quoteLit(password)
	if _, err := conn.Exec(context.WithoutCancel(t.Context()), sql); err != nil {
		t.Fatalf("set the password of %s: %v", role, err)
	}
}

func quoteIdent(s string) string { return `"` + strings.ReplaceAll(s, `"`, `""`) + `"` }
func quoteLit(s string) string   { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
