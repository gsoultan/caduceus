// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package wire

import (
	"os"
	"path/filepath"
	"testing"
)

// The password file was read for the first host alone, and its password
// copied into the configuration every host was dialled with: a second host,
// perhaps another party's, was sent the first host's password. Each host now
// gets its own line, or none.
func TestPasswordFilePerHost(t *testing.T) {
	// A password in the environment counts as given and skips the file; CI
	// runners set one.
	for _, name := range []string{"PGPASSWORD", "PGPASSFILE"} {
		t.Setenv(name, "")
		os.Unsetenv(name)
	}
	path := filepath.Join(t.TempDir(), "pgpass")
	lines := "primary:5432:db:u:first-secret\nreplica:5433:db:u:second-secret\n"
	if err := os.WriteFile(path, []byte(lines), 0o600); err != nil {
		t.Fatal(err)
	}
	config, err := ParseConfig("host=primary,replica,stranger port=5432,5433,5434 dbname=db user=u passfile=" + conninfo(path))
	if err != nil {
		t.Fatal(err)
	}
	want := map[string]string{"primary": "first-secret", "replica": "second-secret", "stranger": ""}
	for _, server := range config.servers() {
		if got := config.at(server).Password; got != want[server.Host] {
			t.Errorf("%s is sent %q, want %q", server.Host, got, want[server.Host])
		}
	}
	// A password given outright goes to every host, as in libpq.
	config, err = ParseConfig("host=primary,stranger dbname=db user=u password=given passfile=" + conninfo(path))
	if err != nil {
		t.Fatal(err)
	}
	for _, server := range config.servers() {
		if got := config.at(server).Password; got != "given" {
			t.Errorf("%s is sent %q, want the given password", server.Host, got)
		}
	}
}
