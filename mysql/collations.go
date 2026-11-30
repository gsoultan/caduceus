// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mysql

// collations are the ids of the collations a connection is commonly opened
// with. Any other is given by its id.
var collations = map[string]byte{
	"binary":             63,
	"latin1_swedish_ci":  8,
	"utf8_general_ci":    33,
	"utf8mb3_general_ci": 33,
	"utf8_bin":           83,
	"utf8mb4_general_ci": 45,
	"utf8mb4_bin":        46,
	"utf8mb4_unicode_ci": 224,
	"utf8mb4_0900_ai_ci": 255,
}
