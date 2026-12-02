// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package stdlib

import (
	"context"
	"database/sql"
	"database/sql/driver"

	"github.com/gsoultan/caduceus/clickhouse"
)

func init() { sql.Register("caduceus-clickhouse", Driver{}) }

// Driver is the database/sql driver.
type Driver struct{}

var (
	_ driver.Driver        = Driver{}
	_ driver.DriverContext = Driver{}
)

// Open opens a connection; database/sql calls it when no Connector is used.
func (d Driver) Open(dsn string) (driver.Conn, error) {
	connector, err := d.OpenConnector(dsn)
	if err != nil {
		return nil, err
	}
	return connector.Connect(context.Background())
}

// OpenConnector parses dsn once, for every connection the pool opens.
func (Driver) OpenConnector(dsn string) (driver.Connector, error) {
	config, err := clickhouse.ParseConfig(dsn)
	if err != nil {
		return nil, err
	}
	return NewConnector(config), nil
}
