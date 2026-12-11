// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

// Package upgrade moves a store written by Pebble v1 to a format that Pebble
// v2, and so caduceus's pebble package, can open.
//
// Pebble v2 reads no store older than format 13, and Pebble v1 made every new
// store at format 1 unless told otherwise, so a program moving from v1 to
// caduceus's pebble finds its existing store refused with
// pebble.ErrFormatTooOld. Upgrade opens it once with Pebble v1 and ratchets it
// to v1's newest format, which v2 reads; the keys are not copied.
//
//	db, err := pebble.NewDB(ctx, config)
//	if errors.Is(err, pebble.ErrFormatTooOld) {
//		if _, err = upgrade.Upgrade(ctx, config.Dir); err == nil {
//			db, err = pebble.NewDB(ctx, config)
//		}
//	}
//
// It is a module of its own because it links Pebble v1, which a program
// that never had a v1 store has no use for.
package upgrade
