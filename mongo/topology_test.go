// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package mongo

import (
	"testing"
	"time"

	"github.com/gsoultan/caduceus/mongo/bson"
)

// fakeTopology is a topology whose servers are described by hand, with no
// monitors running.
func fakeTopology(kind TopologyKind, descs ...description) *topology {
	t := &topology{config: &Config{}, kind: kind, servers: map[string]*server{}, changed: make(chan struct{})}
	for _, d := range descs {
		t.servers[d.address] = &server{address: d.address, topo: t, desc: d}
	}
	return t
}

func TestSelectionByReadPreference(t *testing.T) {
	primary := description{address: "p:1", kind: RSPrimary, rtt: 5 * time.Millisecond}
	near := description{address: "s1:1", kind: RSSecondary, rtt: 2 * time.Millisecond, tags: map[string]string{"dc": "ny"}}
	far := description{address: "s2:1", kind: RSSecondary, rtt: 90 * time.Millisecond, tags: map[string]string{"dc": "sf"}}
	topo := fakeTopology(TopologyReplicaSetWithPrimary, primary, near, far)
	addrs := func(ss []*server) map[string]bool {
		m := map[string]bool{}
		for _, s := range ss {
			m[s.address] = true
		}
		return m
	}
	cases := []struct {
		rp    ReadPreference
		write bool
		want  []string
	}{
		{ReadPreference{}, false, []string{"p:1"}},
		{ReadPreference{Mode: Nearest}, true, []string{"p:1"}},
		{ReadPreference{Mode: Secondary}, false, []string{"s1:1"}},
		{ReadPreference{Mode: Secondary, TagSets: []map[string]string{{"dc": "sf"}}}, false, []string{"s2:1"}},
		{ReadPreference{Mode: Secondary, TagSets: []map[string]string{{"dc": "la"}, {}}}, false, []string{"s1:1"}},
		{ReadPreference{Mode: Nearest}, false, []string{"s1:1", "p:1"}},
		{ReadPreference{Mode: PrimaryPreferred}, false, []string{"p:1"}},
	}
	for i, c := range cases {
		got := addrs(topo.suitable(c.rp, c.write))
		if len(got) != len(c.want) {
			t.Errorf("case %d: got %v want %v", i, got, c.want)
			continue
		}
		for _, w := range c.want {
			if !got[w] {
				t.Errorf("case %d: got %v want %v", i, got, c.want)
			}
		}
	}
	noPrimary := fakeTopology(TopologyReplicaSetNoPrimary, near)
	if len(noPrimary.suitable(ReadPreference{}, false)) != 0 || len(noPrimary.suitable(ReadPreference{Mode: SecondaryPreferred}, false)) != 1 {
		t.Error("selection without a primary")
	}
}

func TestStalePrimaryIgnored(t *testing.T) {
	topo := fakeTopology(TopologyReplicaSetNoPrimary, description{address: "a:1"}, description{address: "b:1"})
	topo.setName = "rs"
	newer, older := bson.NewObjectID(), bson.NilObjectID
	older[11] = 1
	a, b := topo.servers["a:1"], topo.servers["b:1"]
	topo.update(a, description{address: "a:1", kind: RSPrimary, setName: "rs", hosts: []string{"a:1", "b:1"}, setVersion: 2, electionID: newer})
	topo.update(b, description{address: "b:1", kind: RSPrimary, setName: "rs", hosts: []string{"a:1", "b:1"}, setVersion: 1, electionID: older})
	if a.desc.kind != RSPrimary || b.desc.kind != Unknown || topo.kind != TopologyReplicaSetWithPrimary {
		t.Fatalf("a %s b %s topology %s", a.desc.kind, b.desc.kind, topo.kind)
	}
	for _, s := range topo.servers {
		if s.check != nil {
			close(s.stop)
		}
	}
}

func TestParseDescription(t *testing.T) {
	r, _ := bson.Marshal(bson.D{{Key: "isWritablePrimary", Value: true}, {Key: "setName", Value: "rs"}, {Key: "hosts", Value: bson.A{"a:1", "b:1"}}, {Key: "maxWireVersion", Value: int32(25)}, {Key: "logicalSessionTimeoutMinutes", Value: int32(30)}})
	d := parseDescription("a:1", r, time.Millisecond)
	if d.kind != RSPrimary || len(d.hosts) != 2 || d.maxWire != 25 || d.sessionTimeout != 30 {
		t.Fatalf("%+v", d)
	}
	r, _ = bson.Marshal(bson.D{{Key: "ismaster", Value: true}, {Key: "msg", Value: "isdbgrid"}})
	if d := parseDescription("m:1", r, 0); d.kind != Mongos {
		t.Fatalf("mongos read as %s", d.kind)
	}
}
