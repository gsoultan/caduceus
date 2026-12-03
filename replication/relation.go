// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package replication

// Relation is what a Relation message says about a table: enough to name the
// columns of every later row change for it.
type Relation struct {
	ID        uint32
	Namespace string
	Name      string
	Columns   []string
	// Key says, for each column, whether it is in the replica identity. Under
	// REPLICA IDENTITY DEFAULT or USING INDEX the old row of an update or
	// delete holds only those columns.
	Key []bool
	// Types is each column's type OID, which names the format of its values:
	// codec.Natural(Types[i], format, data) decodes one, with format 1 for a
	// TupleBinary value and 0 for TupleText.
	Types []uint32
	// TypeModifiers is each column's atttypmod, -1 where it has none.
	TypeModifiers []int32
}

// parseRelation reads a Relation message after its type byte.
func parseRelation(body []byte) (*Relation, error) {
	r := reader{data: body}
	m, _ := r.relation(0).(*RelationMessage)
	if r.err != nil {
		return nil, r.err
	}
	rel := &Relation{ID: m.RelationID, Namespace: m.Namespace, Name: m.RelationName, Columns: make([]string, len(m.Columns)), Key: make([]bool, len(m.Columns)),
		Types: make([]uint32, len(m.Columns)), TypeModifiers: make([]int32, len(m.Columns))}
	for i, column := range m.Columns {
		rel.Columns[i] = column.Name
		rel.Key[i] = column.Flags&1 != 0
		rel.Types[i] = column.DataType
		rel.TypeModifiers[i] = column.TypeModifier
	}
	return rel, nil
}
