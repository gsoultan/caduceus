// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// ServerKind is what a server is in its deployment.
type ServerKind uint8

// The kinds of server.
const (
	Unknown ServerKind = iota
	Standalone
	RSPrimary
	RSSecondary
	RSArbiter
	RSOther
	RSGhost
	Mongos
	LoadBalancer
)

func (k ServerKind) String() string {
	return [...]string{"Unknown", "Standalone", "RSPrimary", "RSSecondary", "RSArbiter", "RSOther", "RSGhost", "Mongos", "LoadBalancer"}[k]
}

// description is what a hello said of a server.
type description struct {
	address        string
	kind           ServerKind
	setName        string
	hosts          []string
	primary        string
	me             string
	electionID     bson.ObjectID
	setVersion     int64
	minWire        int64
	maxWire        int64
	rtt            time.Duration
	tags           map[string]string
	lastWrite      time.Time
	sessionTimeout int64 // minutes; 0 when sessions are unsupported
	maxBSON        int
	maxMessage     int
	maxBatch       int
	saslMechs      []string
	err            error
	updated        time.Time
}

func parseDescription(address string, r bson.Raw, rtt time.Duration) description {
	d := description{address: address, rtt: rtt, updated: time.Now(), maxBSON: 16 << 20, maxMessage: 48_000_000, maxBatch: 100_000}
	isWritablePrimary, _ := r.Lookup("isWritablePrimary").Bool()
	if !isWritablePrimary {
		isWritablePrimary, _ = r.Lookup("ismaster").Bool()
	}
	secondary, _ := r.Lookup("secondary").Bool()
	arbiter, _ := r.Lookup("arbiterOnly").Bool()
	hidden, _ := r.Lookup("hidden").Bool()
	isreplicaset, _ := r.Lookup("isreplicaset").Bool()
	msg, _ := r.Lookup("msg").StringValue()
	d.setName, _ = r.Lookup("setName").StringValue()
	d.primary, _ = r.Lookup("primary").StringValue()
	d.me, _ = r.Lookup("me").StringValue()
	_, lb := r.LookupErr("serviceId")
	switch {
	case lb == nil:
		d.kind = LoadBalancer
	case msg == "isdbgrid":
		d.kind = Mongos
	case isreplicaset:
		d.kind = RSGhost
	case d.setName != "" && isWritablePrimary:
		d.kind = RSPrimary
	case d.setName != "" && hidden:
		d.kind = RSOther
	case d.setName != "" && secondary:
		d.kind = RSSecondary
	case d.setName != "" && arbiter:
		d.kind = RSArbiter
	case d.setName != "":
		d.kind = RSOther
	default:
		d.kind = Standalone
	}
	for _, key := range []string{"hosts", "passives", "arbiters"} {
		if arr, ok := r.Lookup(key).Document(); ok {
			elems, _ := arr.Elements()
			for _, e := range elems {
				if s, ok := e.Value.StringValue(); ok {
					d.hosts = append(d.hosts, s)
				}
			}
		}
	}
	d.electionID, _ = r.Lookup("electionId").ObjectID()
	d.setVersion, _ = r.Lookup("setVersion").Int()
	d.minWire, _ = r.Lookup("minWireVersion").Int()
	d.maxWire, _ = r.Lookup("maxWireVersion").Int()
	d.sessionTimeout, _ = r.Lookup("logicalSessionTimeoutMinutes").Int()
	if n, ok := r.Lookup("maxBsonObjectSize").Int(); ok && n > 0 {
		d.maxBSON = int(n)
	}
	if n, ok := r.Lookup("maxMessageSizeBytes").Int(); ok && n > 0 {
		d.maxMessage = int(n)
	}
	if n, ok := r.Lookup("maxWriteBatchSize").Int(); ok && n > 0 {
		d.maxBatch = int(n)
	}
	if tags, ok := r.Lookup("tags").Document(); ok {
		d.tags = map[string]string{}
		elems, _ := tags.Elements()
		for _, e := range elems {
			d.tags[e.Key], _ = e.Value.StringValue()
		}
	}
	if t, ok := r.Lookup("lastWrite", "lastWriteDate").Time(); ok {
		d.lastWrite = t
	}
	if arr, ok := r.Lookup("saslSupportedMechs").Document(); ok {
		elems, _ := arr.Elements()
		for _, e := range elems {
			if s, ok := e.Value.StringValue(); ok {
				d.saslMechs = append(d.saslMechs, s)
			}
		}
	}
	return d
}

func (d *description) dataBearing() bool {
	switch d.kind {
	case Standalone, RSPrimary, RSSecondary, Mongos, LoadBalancer:
		return true
	}
	return false
}
