// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package connpool

import (
	"errors"
	"fmt"
	"runtime"
	"strconv"
	"time"
)

// Defaults a Limits falls back to for a field left at zero: package
// caduceus's, so a pool behaves alike whichever database it is for.
const (
	DefaultMaxConnLifetime   = time.Hour
	DefaultMaxConnIdleTime   = 30 * time.Minute
	DefaultHealthCheckPeriod = time.Minute
)

// minDefaultMaxConns is the floor of the default MaxConns, so a single-core
// container still gets a usable pool.
const minDefaultMaxConns = 4

// ErrConfig is a pool configuration that cannot make a pool.
var ErrConfig = errors.New("invalid pool configuration")

// Limits are how many connections a pool keeps and for how long. A negative
// duration turns that behaviour off.
type Limits struct {
	// MaxConns bounds the connections open at once, in use or idle. Zero
	// means 4 or GOMAXPROCS, whichever is more.
	MaxConns int32
	// MinConns is how many connections the pool keeps open while idle,
	// opened in the background.
	MinConns int32
	// MaxConnLifetime closes a connection this long after it was opened,
	// when it is next idle. Zero means DefaultMaxConnLifetime.
	MaxConnLifetime time.Duration
	// MaxConnIdleTime closes a connection left idle this long. Zero means
	// DefaultMaxConnIdleTime.
	MaxConnIdleTime time.Duration
	// HealthCheckPeriod is how often idle connections past their lifetime
	// or idle time are closed, and the pool topped up to MinConns. Zero
	// means DefaultHealthCheckPeriod.
	HealthCheckPeriod time.Duration
}

// WithDefaults fills in what was left at zero, and turns a negative duration
// into zero, which the pool reads as no limit.
func (l Limits) WithDefaults() Limits {
	if l.MaxConns == 0 {
		l.MaxConns = int32(max(minDefaultMaxConns, runtime.GOMAXPROCS(0)))
	}
	l.MaxConnLifetime = orDefault(l.MaxConnLifetime, DefaultMaxConnLifetime)
	l.MaxConnIdleTime = orDefault(l.MaxConnIdleTime, DefaultMaxConnIdleTime)
	l.HealthCheckPeriod = orDefault(l.HealthCheckPeriod, DefaultHealthCheckPeriod)
	return l
}

func orDefault(d, fallback time.Duration) time.Duration {
	switch {
	case d == 0:
		return fallback
	case d < 0:
		return 0
	}
	return d
}

// Validate refuses limits that cannot make a pool, once defaulted.
func (l Limits) Validate() error {
	switch {
	case l.MaxConns < 1:
		return fmt.Errorf("%w: MaxConns is %d", ErrConfig, l.MaxConns)
	case l.MinConns < 0 || l.MinConns > l.MaxConns:
		return fmt.Errorf("%w: MinConns %d is not between 0 and MaxConns %d", ErrConfig, l.MinConns, l.MaxConns)
	}
	return nil
}

// Setting reads one of the connection string settings pgxpool and package
// caduceus read, pool_max_conns, pool_min_conns, pool_max_conn_lifetime,
// pool_max_conn_idle_time and pool_health_check_period, reporting whether
// key was one. Durations are Go durations, such as 30m.
func (l *Limits) Setting(key, value string) (bool, error) {
	switch key {
	case "pool_max_conns", "pool_min_conns":
		n, err := strconv.ParseInt(value, 10, 32)
		if err != nil || n < 0 || (key == "pool_max_conns" && n == 0) {
			return true, fmt.Errorf("%s is not a number of connections", key)
		}
		if key == "pool_max_conns" {
			l.MaxConns = int32(n)
		} else {
			l.MinConns = int32(n)
		}
		return true, nil
	case "pool_max_conn_lifetime", "pool_max_conn_idle_time", "pool_health_check_period":
		d, err := time.ParseDuration(value)
		if err != nil || d <= 0 {
			return true, fmt.Errorf("%s is not a duration", key)
		}
		switch key {
		case "pool_max_conn_lifetime":
			l.MaxConnLifetime = d
		case "pool_max_conn_idle_time":
			l.MaxConnIdleTime = d
		default:
			l.HealthCheckPeriod = d
		}
		return true, nil
	}
	return false, nil
}
