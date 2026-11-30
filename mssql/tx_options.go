// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mssql

import "fmt"

// TxOptions are a transaction's characteristics.
type TxOptions struct {
	// Isolation is the isolation level, such as "READ COMMITTED",
	// "SNAPSHOT" or "SERIALIZABLE"; empty keeps the session's.
	Isolation string
}

var isolationLevels = map[string]bool{
	"READ UNCOMMITTED": true, "READ COMMITTED": true, "REPEATABLE READ": true,
	"SNAPSHOT": true, "SERIALIZABLE": true,
}

func (o TxOptions) begin() (string, error) {
	if o.Isolation == "" {
		return "BEGIN TRANSACTION", nil
	}
	if !isolationLevels[o.Isolation] {
		return "", fmt.Errorf("mssql: unknown isolation level %q", o.Isolation)
	}
	return "SET TRANSACTION ISOLATION LEVEL " + o.Isolation + ";BEGIN TRANSACTION", nil
}
