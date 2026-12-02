// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql/driver"

	"github.com/gsoultan/caduceus/clickhouse"
)

// Connector opens connections with one parsed configuration, for sql.OpenDB.
type Connector struct {
	config *clickhouse.Config
}

var _ driver.Connector = (*Connector)(nil)

// NewConnector returns a Connector for config, which it copies.
func NewConnector(config *clickhouse.Config) *Connector {
	return &Connector{config: config.Copy()}
}

// Connect opens a connection.
func (c *Connector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := clickhouse.ConnectConfig(ctx, c.config.Copy())
	if err != nil {
		return nil, err
	}
	return &Conn{conn: conn}, nil
}

// Driver returns the Driver.
func (*Connector) Driver() driver.Driver { return Driver{} }
