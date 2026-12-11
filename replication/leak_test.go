// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

import (
	"testing"

	"github.com/gsoultan/caduceus/internal/leakcheck"
)

// TestMain fails the run if any goroutine the package started, or an HTTP
// connection it opened, is still alive once every test has finished.
func TestMain(m *testing.M) { leakcheck.Main(m) }
