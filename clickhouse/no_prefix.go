// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

// noPrefix is embedded by the columns whose serialization has no state.
type noPrefix struct{}

func (noPrefix) prefix(*Conn) error { return nil }
