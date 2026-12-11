// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package upgrade

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"strconv"
	"strings"

	v1 "github.com/cockroachdb/pebble"
)

// minV2Format is the oldest format Pebble v2 opens: its FormatMinSupported,
// which is FormatFlushableIngest in both versions.
const minV2Format = v1.FormatFlushableIngest

// Upgrade moves the store in dir to a format Pebble v2 opens, and reports
// whether it had to. A directory that does not exist, holds no store, or
// holds one already new enough is left as it is. The store must not be open;
// Pebble's lock file refuses it if it is.
//
// It cannot be undone: Pebble v1 releases older than v1.1 can no longer open
// the store afterwards. The keys stay where they are; the upgrade rewrites
// only what the newer format needs, which for a store still at format 1 can
// mean compacting the tables Pebble marks for it.
func Upgrade(ctx context.Context, dir string) (bool, error) {
	if err := ctx.Err(); err != nil {
		return false, err
	}
	v, err := storeFormat(dir)
	if err != nil || v == 0 || v >= int(minV2Format) {
		return false, err
	}
	db, err := v1.Open(dir, &v1.Options{ErrorIfNotExists: true, Logger: quiet{}})
	if err != nil {
		return false, err
	}
	err = db.RatchetFormatMajorVersion(v1.FormatNewest)
	if cerr := db.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return false, err
	}
	return true, nil
}

// storeFormat reads the format major version of the store in dir from its
// file names, as Pebble does: the format marker with the highest sequence
// (marker.format-version.<sequence>.<version>), or, with no marker, 1 if
// there is a CURRENT file, the format that predates the marker. It returns 0
// for a missing directory or one with no store. Pebble v1's own Peek is no
// use here: it fails on every format newer than v1 knows, which is what a
// store v2 wrote is at.
func storeFormat(dir string) (int, error) {
	entries, err := os.ReadDir(dir)
	if errors.Is(err, fs.ErrNotExist) {
		return 0, nil
	}
	if err != nil {
		return 0, err
	}
	version, seq, current := 0, -1, false
	for _, e := range entries {
		name := e.Name()
		if name == "CURRENT" {
			current = true
			continue
		}
		rest, ok := strings.CutPrefix(name, "marker.format-version.")
		if !ok {
			continue
		}
		s, v, ok := strings.Cut(rest, ".")
		if !ok {
			continue
		}
		sn, err1 := strconv.Atoi(s)
		vn, err2 := strconv.Atoi(v)
		if err1 != nil || err2 != nil || sn <= seq {
			continue
		}
		version, seq = vn, sn
	}
	if seq < 0 && current {
		return 1, nil
	}
	return version, nil
}

// quiet drops Pebble's informational lines, such as the WALs it replays, and
// passes on its fatal errors.
type quiet struct{}

func (quiet) Infof(string, ...any) {}

func (quiet) Fatalf(format string, args ...any) { v1.DefaultLogger.Fatalf(format, args...) }
