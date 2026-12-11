// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package pebble

import (
	"fmt"
	"os"
	"strconv"
	"strings"

	pb "github.com/cockroachdb/pebble/v2"
)

// formatMarker starts the name of the file whose last field is a store's
// format major version: marker.format-version.<sequence>.<version>.
const formatMarker = "marker.format-version."

// storeFormat reads the format major version of the store in dir from its
// file names, as Pebble does: the marker with the highest sequence, or, with
// no marker, 1 if there is a CURRENT file (Pebble v1's default format, which
// predates the marker). It returns 0 where there is no store, or the
// directory cannot be read, and leaves that for Open to report.
func storeFormat(dir string) int {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return 0
	}
	version, seq, current := 0, -1, false
	for _, e := range entries {
		name := e.Name()
		if name == "CURRENT" {
			current = true
			continue
		}
		rest, ok := strings.CutPrefix(name, formatMarker)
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
		return 1
	}
	return version
}

// checkFormat refuses a store written in a format older than Pebble v2 reads,
// with ErrFormatTooOld, before Pebble refuses it with an error only its text
// tells apart.
func checkFormat(dir string) error {
	v := storeFormat(dir)
	if v == 0 || v >= int(pb.FormatMinSupported) {
		return nil
	}
	return fmt.Errorf("%w: %q is at format %d, and the oldest this reads is %d",
		ErrFormatTooOld, dir, v, int(pb.FormatMinSupported))
}
