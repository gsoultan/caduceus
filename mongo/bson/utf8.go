// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package bson

import "unicode/utf8"

func utf8Valid(s string) bool { return utf8.ValidString(s) }
