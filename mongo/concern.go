// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"fmt"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// ReadMode is which members of a replica set a read may go to.
type ReadMode uint8

// The read preference modes.
const (
	Primary ReadMode = iota
	PrimaryPreferred
	Secondary
	SecondaryPreferred
	Nearest
)

func (m ReadMode) String() string {
	switch m {
	case PrimaryPreferred:
		return "primaryPreferred"
	case Secondary:
		return "secondary"
	case SecondaryPreferred:
		return "secondaryPreferred"
	case Nearest:
		return "nearest"
	}
	return "primary"
}

func parseReadMode(s string) (ReadMode, error) {
	for m := Primary; m <= Nearest; m++ {
		if m.String() == s {
			return m, nil
		}
	}
	return 0, fmt.Errorf("unknown readPreference %q", s)
}

// ReadPreference chooses the server a read goes to. The zero value is
// Primary.
type ReadPreference struct {
	Mode ReadMode
	// TagSets are tried in order: the first that some eligible member
	// matches every tag of wins. An empty set matches every member.
	TagSets []map[string]string
	// MaxStaleness leaves out a secondary further behind the primary than
	// this; zero means no limit. It must be at least 90 seconds.
	MaxStaleness time.Duration
}

func (rp ReadPreference) document() bson.D {
	d := bson.D{{Key: "mode", Value: rp.Mode.String()}}
	if len(rp.TagSets) > 0 {
		sets := bson.A{}
		for _, ts := range rp.TagSets {
			m := bson.M{}
			for k, v := range ts {
				m[k] = v
			}
			sets = append(sets, m)
		}
		d = append(d, bson.E{Key: "tags", Value: sets})
	}
	if rp.MaxStaleness > 0 {
		d = append(d, bson.E{Key: "maxStalenessSeconds", Value: int32(rp.MaxStaleness / time.Second)})
	}
	return d
}

// ReadConcern is the isolation a read asks for: "local", "available",
// "majority", "linearizable" or "snapshot". Empty leaves it to the server.
type ReadConcern struct {
	Level string
}

// WriteConcern is how far a write must be acknowledged before it returns.
type WriteConcern struct {
	// W is a number of members (0 for none, which is not acknowledged at
	// all), or "majority", or a custom mode's name; nil leaves it to the
	// server.
	W any
	// Journal waits for the journal when true.
	Journal *bool
	// WTimeout bounds the wait for W.
	WTimeout time.Duration
}

// Majority is a write concern of "majority".
func Majority() *WriteConcern { return &WriteConcern{W: "majority"} }

func (wc *WriteConcern) document() bson.D {
	if wc == nil {
		return nil
	}
	var d bson.D
	switch w := wc.W.(type) {
	case nil:
	case int:
		d = append(d, bson.E{Key: "w", Value: int32(w)})
	case int32, int64, string:
		d = append(d, bson.E{Key: "w", Value: w})
	}
	if wc.Journal != nil {
		d = append(d, bson.E{Key: "j", Value: *wc.Journal})
	}
	if wc.WTimeout > 0 {
		d = append(d, bson.E{Key: "wtimeout", Value: int64(wc.WTimeout / time.Millisecond)})
	}
	return d
}

// acknowledged reports whether the server answers a write under wc.
func (wc *WriteConcern) acknowledged() bool {
	if wc == nil {
		return true
	}
	switch w := wc.W.(type) {
	case int:
		return w != 0 || wc.Journal != nil && *wc.Journal
	case int32:
		return w != 0 || wc.Journal != nil && *wc.Journal
	case int64:
		return w != 0 || wc.Journal != nil && *wc.Journal
	}
	return true
}
