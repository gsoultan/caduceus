// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// Result is what a statement reported: the rows it changed, or matched with
// FoundRows, and the AUTO_INCREMENT id it generated.
type Result struct {
	RowsAffected uint64
	LastInsertID uint64
	Warnings     uint16
}

func (ok okPacket) public() Result {
	return Result{RowsAffected: ok.affectedRows, LastInsertID: ok.lastInsertID, Warnings: ok.warnings}
}
