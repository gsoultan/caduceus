// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package clickhouse

import "fmt"

// ServerInfo is what the server says of itself in its hello.
type ServerInfo struct {
	Name        string
	DisplayName string
	Major       uint64
	Minor       uint64
	Patch       uint64
	// Revision is the protocol revision the connection speaks, the lower of
	// the server's and the client's.
	Revision uint64
	Timezone string
}

// Version is the server's version, such as "25.8.3".
func (s ServerInfo) Version() string { return fmt.Sprintf("%d.%d.%d", s.Major, s.Minor, s.Patch) }
