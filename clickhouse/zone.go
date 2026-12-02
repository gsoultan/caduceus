// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import (
	"fmt"
	"strings"
	"time"
)

// zone is the location args[i] names, quoted, or the connection's if there
// is no such argument.
func (c *Conn) zone(args []string, i int) (*time.Location, error) {
	if i >= len(args) {
		return c.location, nil
	}
	name := strings.Trim(args[i], "'")
	if loc, ok := c.zones[name]; ok {
		return loc, nil
	}
	loc, err := time.LoadLocation(name)
	if err != nil {
		return nil, fmt.Errorf("clickhouse: time zone %q: %w", name, err)
	}
	if c.zones == nil {
		c.zones = map[string]*time.Location{}
	}
	if len(c.zones) < 64 {
		c.zones[name] = loc
	}
	return loc, nil
}
