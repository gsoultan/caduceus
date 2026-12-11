// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package neo4j

import (
	"errors"
	"reflect"
	"testing"
	"unsafe"

	"github.com/gsoultan/caduceus/internal/intern"
)

func packNode(id int64, labels []string, props map[string]any, elementID string) []byte {
	p := packer{utc: true}
	fields := 3
	if elementID != "" {
		fields = 4
	}
	p.structHeader(fields, tagNode)
	p.int(id)
	p.stringList(labels)
	if err := p.value(props, 0); err != nil {
		panic(err)
	}
	if elementID != "" {
		p.string(elementID)
	}
	return p.buf
}

func TestNodeDecodesAsTheGenericPathDid(t *testing.T) {
	for _, want := range []Node{
		{ID: 7, Labels: []string{"Person"}, Props: map[string]any{"name": "Ada", "born": int64(1815)}},
		{ID: 1 << 40, Labels: []string{"A", "B"}, Props: map[string]any{}, ElementID: "4:abc:7"},
		{ID: -3, Labels: []string{}, Props: map[string]any{"list": []any{int64(1), "x"}}},
	} {
		u := unpacker{buf: packNode(want.ID, want.Labels, want.Props, want.ElementID)}
		got, err := u.value(0)
		if err != nil {
			t.Fatal(err)
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("got %#v, want %#v", got, want)
		}
		if u.pos != len(u.buf) {
			t.Errorf("read %d of %d bytes", u.pos, len(u.buf))
		}
	}
}

func TestNodeInternsKeysAndLabels(t *testing.T) {
	var names intern.Table
	data := packNode(1, []string{"Person"}, map[string]any{"name": "Ada"}, "")
	var nodes [2]Node
	for i := range nodes {
		u := unpacker{buf: data, names: &names}
		v, err := u.value(0)
		if err != nil {
			t.Fatal(err)
		}
		nodes[i] = v.(Node)
	}
	if unsafe.StringData(nodes[0].Labels[0]) != unsafe.StringData(nodes[1].Labels[0]) {
		t.Error("the label was allocated twice")
	}
	for k := range nodes[1].Props {
		for k0 := range nodes[0].Props {
			if unsafe.StringData(k) != unsafe.StringData(k0) {
				t.Error("the key was allocated twice")
			}
		}
	}
}

func TestNodeRefusesWrongFields(t *testing.T) {
	for _, b := range [][]byte{
		{0xB3, tagNode, 0x81, 'x', 0x90, 0xA0},                // id not an integer
		{0xB3, tagNode, 1, 0x81, 'x', 0xA0},                   // labels not a list
		{0xB3, tagNode, 1, 0x91, 1, 0xA0},                     // a label not a string
		{0xB3, tagNode, 1, 0x90, 0x90},                        // props not a map
		{0xB4, tagNode, 1, 0x90, 0xA0, 1},                     // element id not a string
		{0xB3, tagNode, 1, markerList32, 0, 0, 0, 9},          // more labels than bytes
		{0xB4, tagNode, 1, 0x90, 0xA0, markerString8, 9, 'a'}, // a short element id
	} {
		u := unpacker{buf: b}
		if v, err := u.value(0); !errors.Is(err, ErrMalformed) {
			t.Errorf("% x read as %#v, %v", b, v, err)
		}
	}
}
