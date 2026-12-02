// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// notNull is embedded by the columns that cannot hold NULL.
type notNull struct{}

func (notNull) isNull([]byte, int) bool { return false }
