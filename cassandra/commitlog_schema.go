// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package cassandra

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
)

// clTable is what reading a table's mutations needs of its schema.
type clTable struct {
	id             UUID
	keyspace, name string
	cdc            bool
	partition      []*clColumn
	clustering     []*clColumn
	// columns are the regular and static columns, and the dropped ones
	// whose data a segment may still hold, by name.
	columns map[string]*clColumn
}

// clColumn is a column and how its values are laid out in a mutation.
type clColumn struct {
	name    string
	typ     Type
	complex bool // a collection or a user-defined type that is not frozen
	fixed   int  // the size of a value of a fixed-size type, or -1
	dropped bool
}

// clSchema is the tables of the cluster, by id.
type clSchema map[UUID]*clTable

// loadSchema reads the tables, their columns and the user-defined types from
// system_schema.
func (s *Session) loadSchema(ctx context.Context) (clSchema, error) {
	udts := map[string][2][]string{} // keyspace.type → field names, types
	it := s.Query(ctx, "SELECT keyspace_name, type_name, field_names, field_types FROM system_schema.types")
	for it.Next() {
		var ks, name string
		var names, types []string
		if err := it.Scan(&ks, &name, &names, &types); err != nil {
			it.Close()
			return nil, err
		}
		udts[ks+"."+name] = [2][]string{names, types}
	}
	if err := it.Close(); err != nil {
		return nil, err
	}

	schema := clSchema{}
	byName := map[string]*clTable{}
	it = s.Query(ctx, "SELECT keyspace_name, table_name, id, cdc FROM system_schema.tables")
	for it.Next() {
		t := &clTable{columns: map[string]*clColumn{}}
		var cdcOn *bool
		if err := it.Scan(&t.keyspace, &t.name, &t.id, &cdcOn); err != nil {
			it.Close()
			return nil, err
		}
		t.cdc = cdcOn != nil && *cdcOn
		schema[t.id] = t
		byName[t.keyspace+"."+t.name] = t
	}
	if err := it.Close(); err != nil {
		return nil, err
	}

	type keyCol struct {
		col *clColumn
		pos int
	}
	pks, cks := map[*clTable][]keyCol{}, map[*clTable][]keyCol{}
	it = s.Query(ctx, "SELECT keyspace_name, table_name, column_name, kind, position, type FROM system_schema.columns")
	for it.Next() {
		var ks, table, name, kind, typ string
		var pos int
		if err := it.Scan(&ks, &table, &name, &kind, &pos, &typ); err != nil {
			it.Close()
			return nil, err
		}
		t := byName[ks+"."+table]
		if t == nil {
			continue
		}
		c, err := newColumn(name, typ, ks, udts)
		if err != nil {
			it.Close()
			return nil, fmt.Errorf("cassandra: column %s of %s.%s: %w", name, ks, table, err)
		}
		switch kind {
		case "partition_key":
			pks[t] = append(pks[t], keyCol{c, pos})
		case "clustering":
			cks[t] = append(cks[t], keyCol{c, pos})
		default:
			t.columns[name] = c
		}
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	byPos := func(a, b keyCol) int { return a.pos - b.pos }
	for t, cols := range pks {
		slices.SortFunc(cols, byPos)
		for _, c := range cols {
			t.partition = append(t.partition, c.col)
		}
	}
	for t, cols := range cks {
		slices.SortFunc(cols, byPos)
		for _, c := range cols {
			t.clustering = append(t.clustering, c.col)
		}
	}

	it = s.Query(ctx, "SELECT keyspace_name, table_name, column_name, type FROM system_schema.dropped_columns")
	for it.Next() {
		var ks, table, name, typ string
		if err := it.Scan(&ks, &table, &name, &typ); err != nil {
			it.Close()
			return nil, err
		}
		t := byName[ks+"."+table]
		if t == nil || t.columns[name] != nil {
			continue
		}
		// A dropped column's type is recorded with its user-defined types
		// replaced by tuples, so it parses without them.
		if c, err := newColumn(name, typ, ks, udts); err == nil {
			c.dropped = true
			t.columns[name] = c
		}
	}
	if err := it.Close(); err != nil {
		return nil, err
	}
	return schema, nil
}

func newColumn(name, typ, keyspace string, udts map[string][2][]string) (*clColumn, error) {
	p := typeParser{s: typ, keyspace: keyspace, udts: udts}
	t, frozen := p.parse(0)
	if p.err == nil && p.i != len(p.s) {
		p.err = fmt.Errorf("unexpected %q", p.s[p.i:])
	}
	if p.err != nil {
		return nil, fmt.Errorf("type %q: %w", typ, p.err)
	}
	c := &clColumn{name: name, typ: t, fixed: fixedLength(&t)}
	switch t.ID {
	case TypeList, TypeSet, TypeMap, TypeUDT:
		c.complex = !frozen
	}
	if c.complex {
		c.fixed = -1
	}
	return c, nil
}

// fixedLength is the size of the types Cassandra stores without a length,
// or -1.
func fixedLength(t *Type) int {
	switch t.ID {
	case TypeBoolean:
		return 1
	case TypeInt, TypeFloat:
		return 4
	case TypeBigint, TypeDouble, TypeTimestamp:
		return 8
	case TypeUUID, TypeTimeUUID:
		return 16
	case TypeCustom:
		if t.Elem != nil {
			if n := fixedLength(t.Elem); n >= 0 {
				return n * t.Dimension
			}
		}
	}
	return -1
}

// typeParser parses a type as system_schema.columns writes it, such as
// frozen<map<text, list<int>>>.
type typeParser struct {
	s        string
	i        int
	keyspace string
	udts     map[string][2][]string
	err      error
}

var cqlTypes = map[string]TypeID{
	"ascii": TypeASCII, "bigint": TypeBigint, "blob": TypeBlob, "boolean": TypeBoolean,
	"counter": TypeCounter, "decimal": TypeDecimal, "double": TypeDouble, "float": TypeFloat,
	"int": TypeInt, "timestamp": TypeTimestamp, "uuid": TypeUUID, "text": TypeVarchar,
	"varchar": TypeVarchar, "varint": TypeVarint, "timeuuid": TypeTimeUUID, "inet": TypeInet,
	"date": TypeDate, "time": TypeTime, "smallint": TypeSmallint, "tinyint": TypeTinyint,
	"duration": TypeDuration,
}

func (p *typeParser) space() {
	for p.i < len(p.s) && p.s[p.i] == ' ' {
		p.i++
	}
}

func (p *typeParser) expect(c byte) {
	p.space()
	if p.err == nil && (p.i >= len(p.s) || p.s[p.i] != c) {
		p.err = fmt.Errorf("expected %q at %d", c, p.i)
	}
	p.i++
}

func (p *typeParser) ident() string {
	p.space()
	if p.i < len(p.s) && p.s[p.i] == '"' {
		var b strings.Builder
		for p.i++; p.i < len(p.s); p.i++ {
			if p.s[p.i] == '"' {
				if p.i+1 < len(p.s) && p.s[p.i+1] == '"' {
					b.WriteByte('"')
					p.i++
					continue
				}
				p.i++
				return b.String()
			}
			b.WriteByte(p.s[p.i])
		}
		p.err = fmt.Errorf("unterminated name")
		return ""
	}
	start := p.i
	for p.i < len(p.s) && (p.s[p.i] == '_' || p.s[p.i] == '.' || p.s[p.i] >= '0' && p.s[p.i] <= '9' ||
		p.s[p.i] >= 'a' && p.s[p.i] <= 'z' || p.s[p.i] >= 'A' && p.s[p.i] <= 'Z') {
		p.i++
	}
	if start == p.i && p.err == nil {
		p.err = fmt.Errorf("expected a type at %d", p.i)
	}
	return p.s[start:p.i]
}

// parse returns the type and whether it was frozen.
func (p *typeParser) parse(depth int) (Type, bool) {
	if depth > 32 {
		p.err = fmt.Errorf("too deeply nested")
		return Type{}, false
	}
	p.space()
	if p.i < len(p.s) && p.s[p.i] == '\'' {
		end := strings.IndexByte(p.s[p.i+1:], '\'')
		if end < 0 {
			p.err = fmt.Errorf("unterminated custom type")
			return Type{}, false
		}
		class := p.s[p.i+1 : p.i+1+end]
		p.i += end + 2
		if class == durationClass {
			return Type{ID: TypeDuration}, false
		}
		return Type{ID: TypeCustom, Custom: class}, false
	}
	name := p.ident()
	if p.err != nil {
		return Type{}, false
	}
	switch strings.ToLower(name) {
	case "frozen":
		p.expect('<')
		t, _ := p.parse(depth + 1)
		p.expect('>')
		return t, true
	case "list", "set":
		p.expect('<')
		e, _ := p.parse(depth + 1)
		p.expect('>')
		id := TypeList
		if strings.EqualFold(name, "set") {
			id = TypeSet
		}
		return Type{ID: id, Elem: &e}, false
	case "map":
		p.expect('<')
		k, _ := p.parse(depth + 1)
		p.expect(',')
		v, _ := p.parse(depth + 1)
		p.expect('>')
		return Type{ID: TypeMap, Key: &k, Elem: &v}, false
	case "tuple":
		p.expect('<')
		t := Type{ID: TypeTuple}
		for p.err == nil {
			e, _ := p.parse(depth + 1)
			t.Elems = append(t.Elems, e)
			p.space()
			if p.i < len(p.s) && p.s[p.i] == ',' {
				p.i++
				continue
			}
			break
		}
		p.expect('>')
		return t, true
	case "vector":
		p.expect('<')
		e, _ := p.parse(depth + 1)
		p.expect(',')
		p.space()
		start := p.i
		for p.i < len(p.s) && p.s[p.i] >= '0' && p.s[p.i] <= '9' {
			p.i++
		}
		dim, err := strconv.Atoi(p.s[start:p.i])
		if err != nil || dim <= 0 || dim > 1<<20 {
			p.err = fmt.Errorf("invalid vector dimension")
		}
		p.expect('>')
		return Type{ID: TypeCustom, Custom: vectorClass, Elem: &e, Dimension: dim}, true
	}
	if id, ok := cqlTypes[strings.ToLower(name)]; ok {
		return Type{ID: id}, false
	}
	ks, typ := p.keyspace, name
	if k, n, ok := strings.Cut(name, "."); ok {
		ks, typ = k, n
	}
	def, ok := p.udts[ks+"."+typ]
	if !ok {
		p.err = fmt.Errorf("unknown type %s", name)
		return Type{}, false
	}
	t := Type{ID: TypeUDT, Keyspace: ks, Name: typ}
	for i, field := range def[0] {
		if i >= len(def[1]) {
			break
		}
		sub := typeParser{s: def[1][i], keyspace: ks, udts: p.udts}
		ft, _ := sub.parse(depth + 1)
		if sub.err != nil {
			p.err = sub.err
			return Type{}, false
		}
		t.Fields = append(t.Fields, Field{Name: field, Type: ft})
	}
	return t, false
}
