// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

//go:build race

package pebble

// raceEnabled is set under -race, which drops sync.Pool items at random and
// so allocates where a normal build does not.
const raceEnabled = true
