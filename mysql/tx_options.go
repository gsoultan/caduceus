// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

import "fmt"

// TxOptions are a transaction's characteristics.
type TxOptions struct {
	// Isolation is the isolation level, such as "READ COMMITTED" or
	// "SERIALIZABLE"; empty keeps the session's.
	Isolation string
	// ReadOnly starts the transaction READ ONLY.
	ReadOnly bool
}

var isolationLevels = map[string]bool{
	"READ UNCOMMITTED": true, "READ COMMITTED": true,
	"REPEATABLE READ": true, "SERIALIZABLE": true,
}

func (o TxOptions) statements() (isolation, begin string, err error) {
	if o.Isolation != "" {
		if !isolationLevels[o.Isolation] {
			return "", "", fmt.Errorf("mysql: unknown isolation level %q", o.Isolation)
		}
		isolation = "SET TRANSACTION ISOLATION LEVEL " + o.Isolation
	}
	begin = "START TRANSACTION"
	if o.ReadOnly {
		begin += " READ ONLY"
	}
	return isolation, begin, nil
}
