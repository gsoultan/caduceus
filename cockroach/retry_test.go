// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cockroach

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"testing"
	"time"

	"github.com/gsoultan/caduceus/wire"
)

// script is a transaction that records the statements run in it and fails
// RELEASE as it is told.
type script struct {
	ran     []string
	release []error
}

func (s *script) exec(_ context.Context, q string) error {
	s.ran = append(s.ran, q)
	if q == "RELEASE SAVEPOINT cockroach_restart" && len(s.release) > 0 {
		err := s.release[0]
		s.release = s.release[1:]
		return err
	}
	return nil
}

func TestRetryLoop(t *testing.T) {
	retry := &wire.Error{Severity: "ERROR", Code: "40001", Message: "restart transaction"}
	ctx := context.Background()

	t.Run("fn fails twice, then commits", func(t *testing.T) {
		s := &script{}
		runs := 0
		err := Retrier{}.run(ctx, s.exec, func() error {
			if runs++; runs < 3 {
				return fmt.Errorf("wrapped: %w", retry)
			}
			return nil
		})
		want := []string{"SAVEPOINT cockroach_restart", "ROLLBACK TO SAVEPOINT cockroach_restart", "ROLLBACK TO SAVEPOINT cockroach_restart", "RELEASE SAVEPOINT cockroach_restart"}
		if err != nil || runs != 3 || !slices.Equal(s.ran, want) {
			t.Fatalf("err %v, runs %d, ran %q", err, runs, s.ran)
		}
	})
	t.Run("RELEASE fails with 40001", func(t *testing.T) {
		s := &script{release: []error{retry}}
		runs := 0
		if err := (Retrier{}).run(ctx, s.exec, func() error { runs++; return nil }); err != nil || runs != 2 {
			t.Fatalf("err %v, runs %d", err, runs)
		}
	})
	t.Run("RELEASE outcome unknown", func(t *testing.T) {
		for _, cause := range []error{&wire.Error{Code: "40003"}, io.ErrUnexpectedEOF} {
			s := &script{release: []error{cause}}
			err := Retrier{}.run(ctx, s.exec, func() error { return nil })
			var amb *AmbiguousCommitError
			if !errors.As(err, &amb) || !errors.Is(err, cause) {
				t.Errorf("%v: %v", cause, err)
			}
		}
		s := &script{release: []error{&wire.Error{Code: "23505"}}}
		var amb *AmbiguousCommitError
		if err := (Retrier{}).run(ctx, s.exec, func() error { return nil }); err == nil || errors.As(err, &amb) {
			t.Errorf("a unique violation at RELEASE: %v", err)
		}
	})
	t.Run("fn's own error", func(t *testing.T) {
		mine := errors.New("mine")
		s := &script{}
		if err := (Retrier{}).run(ctx, s.exec, func() error { return mine }); err != mine || len(s.ran) != 1 {
			t.Fatalf("err %v, ran %q", err, s.ran)
		}
	})
	t.Run("the limit", func(t *testing.T) {
		s := &script{}
		runs := 0
		err := Retrier{MaxRetries: 1}.run(ctx, s.exec, func() error { runs++; return retry })
		var limit *RetryLimitError
		if !errors.As(err, &limit) || limit.Retries != 1 || runs != 2 || !IsRetryable(err) {
			t.Fatalf("err %v, runs %d", err, runs)
		}
	})
	t.Run("the context ends between retries", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(ctx, 20*time.Millisecond)
		defer cancel()
		s := &script{}
		err := Retrier{MaxRetries: -1}.run(ctx, s.exec, func() error { return retry })
		if !errors.Is(err, context.DeadlineExceeded) || !IsRetryable(err) {
			t.Fatalf("err %v", err)
		}
	})
}

func TestAsOf(t *testing.T) {
	at := time.Unix(1700000000, 5)
	for got, want := range map[string]string{
		At(at).Clause():                       "AS OF SYSTEM TIME '1700000000000000005.0000000000'",
		Ago(1500 * time.Millisecond).Clause(): "AS OF SYSTEM TIME '-1500000us'",
		Ago(-2 * time.Second).Clause():        "AS OF SYSTEM TIME '-2000000us'",
		FollowerRead().Clause():               "AS OF SYSTEM TIME follower_read_timestamp()",
		MaxStaleness(time.Second).Clause():    "AS OF SYSTEM TIME with_max_staleness('1000000us')",
		AsOf{}.Clause():                       "",
	} {
		if got != want {
			t.Errorf("%q, want %q", got, want)
		}
	}
}

func TestParseConfig(t *testing.T) {
	c, err := ParseConfig("postgres://root@localhost:26257/defaultdb")
	if err != nil || c.MaxProtocolVersion != wire.Protocol30 {
		t.Fatalf("%v %v", c, err)
	}
	c, err = ParseConfig("postgres://root@localhost:26257/defaultdb?max_protocol_version=3.2")
	if err != nil || c.MaxProtocolVersion != wire.Protocol32 {
		t.Fatalf("an explicit version: %v %v", c, err)
	}
	p, err := ParsePoolConfig("postgres://root@localhost:26257/defaultdb?pool_max_conns=3")
	if err != nil || p.ConnConfig.MaxProtocolVersion != wire.Protocol30 || p.MaxConns != 3 {
		t.Fatalf("pool: %v %v", p, err)
	}
}
