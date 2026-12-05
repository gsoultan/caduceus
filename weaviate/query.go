// Copyright (c) 2026 Gembit Soultan Shirazi <gembit.soultan@gmail.com>. All rights reserved.

package weaviate

import (
	"context"
	"encoding/json"
	"fmt"
	"math"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Where is a filter: a comparison of a property with a value, or And or
// Or of other filters. Build one with Eq, Gt, Like, And and the others.
type Where struct {
	Operator string
	// Path is the property, or a reference's path to one.
	Path     []string
	Value    any
	Operands []*Where
}

func compare(op, path string, v any) *Where {
	return &Where{Operator: op, Path: strings.Split(path, "."), Value: v}
}

// Eq matches objects whose property at path equals v. A path such as
// author.Author.name follows a reference.
func Eq(path string, v any) *Where { return compare("Equal", path, v) }

// Ne matches a property not equal to v.
func Ne(path string, v any) *Where { return compare("NotEqual", path, v) }

// Gt matches a property greater than v.
func Gt(path string, v any) *Where { return compare("GreaterThan", path, v) }

// Gte matches a property greater than or equal to v.
func Gte(path string, v any) *Where { return compare("GreaterThanEqual", path, v) }

// Lt matches a property less than v.
func Lt(path string, v any) *Where { return compare("LessThan", path, v) }

// Lte matches a property less than or equal to v.
func Lte(path string, v any) *Where { return compare("LessThanEqual", path, v) }

// Like matches text against a pattern, with ? for one character and * for
// any number.
func Like(path, pattern string) *Where { return compare("Like", path, pattern) }

// ContainsAny matches an array property holding any of values, a slice.
func ContainsAny(path string, values any) *Where { return compare("ContainsAny", path, values) }

// ContainsAll matches an array property holding all of values, a slice.
func ContainsAll(path string, values any) *Where { return compare("ContainsAll", path, values) }

// IsNull matches a property that is null, or, with null false, one that
// is not. The class needs indexNullState.
func IsNull(path string, null bool) *Where { return compare("IsNull", path, null) }

// And matches what every filter matches.
func And(filters ...*Where) *Where { return &Where{Operator: "And", Operands: filters} }

// Or matches what any filter matches.
func Or(filters ...*Where) *Where { return &Where{Operator: "Or", Operands: filters} }

const maxWhereDepth = 32

// field is the key Weaviate gives the value's type.
func valueField(v any) (string, any, error) {
	switch v := v.(type) {
	case string:
		return "valueText", v, nil
	case bool:
		return "valueBoolean", v, nil
	case int:
		return "valueInt", int64(v), nil
	case int32:
		return "valueInt", int64(v), nil
	case int64:
		return "valueInt", v, nil
	case float32:
		return "valueNumber", float64(v), nil
	case float64:
		return "valueNumber", v, nil
	case time.Time:
		return "valueDate", v.Format(time.RFC3339Nano), nil
	case []string:
		return "valueTextArray", v, nil
	case []int:
		out := make([]int64, len(v))
		for i, x := range v {
			out[i] = int64(x)
		}
		return "valueIntArray", out, nil
	case []int64:
		return "valueIntArray", v, nil
	case []float64:
		return "valueNumberArray", v, nil
	case []bool:
		return "valueBooleanArray", v, nil
	}
	return "", nil, fmt.Errorf("weaviate: cannot filter on a %T", v)
}

var operators = map[string]bool{
	"Equal": true, "NotEqual": true, "GreaterThan": true, "GreaterThanEqual": true, "LessThan": true,
	"LessThanEqual": true, "Like": true, "ContainsAny": true, "ContainsAll": true, "IsNull": true,
	"And": true, "Or": true, "WithinGeoRange": true,
}

func (w *Where) check(depth int) error {
	if w == nil {
		return fmt.Errorf("weaviate: a nil filter")
	}
	if depth > maxWhereDepth {
		return fmt.Errorf("weaviate: the filter nests too deeply")
	}
	if !operators[w.Operator] {
		return fmt.Errorf("weaviate: unknown filter operator %q", w.Operator)
	}
	if w.Operator == "And" || w.Operator == "Or" {
		if len(w.Operands) == 0 {
			return fmt.Errorf("weaviate: %s needs filters", w.Operator)
		}
		for _, o := range w.Operands {
			if err := o.check(depth + 1); err != nil {
				return err
			}
		}
		return nil
	}
	if len(w.Path) == 0 {
		return fmt.Errorf("weaviate: a filter needs a path")
	}
	if f, ok := w.Value.(float64); ok && (math.IsNaN(f) || math.IsInf(f, 0)) {
		return fmt.Errorf("weaviate: cannot filter on %v", f)
	}
	_, _, err := valueField(w.Value)
	return err
}

// json is the filter as the REST API has it.
func (w *Where) json() (map[string]any, error) {
	if err := w.check(0); err != nil {
		return nil, err
	}
	return w.jsonUnchecked(), nil
}

func (w *Where) jsonUnchecked() map[string]any {
	m := map[string]any{"operator": w.Operator}
	if len(w.Operands) > 0 {
		ops := make([]any, len(w.Operands))
		for i, o := range w.Operands {
			ops[i] = o.jsonUnchecked()
		}
		m["operands"] = ops
		return m
	}
	m["path"] = w.Path
	key, v, _ := valueField(w.Value)
	m[key] = v
	return m
}

// graphql writes the filter as a GraphQL input object, whose keys and
// operator are bare and whose strings are quoted as JSON quotes them,
// which GraphQL reads the same.
func (w *Where) graphql(b *strings.Builder) error {
	if err := w.check(0); err != nil {
		return err
	}
	return gqlValue(b, w.jsonUnchecked(), 0)
}

func gqlValue(b *strings.Builder, v any, depth int) error {
	if depth > 2*maxWhereDepth+4 {
		return fmt.Errorf("weaviate: the filter nests too deeply")
	}
	switch v := v.(type) {
	case map[string]any:
		b.WriteByte('{')
		first := true
		// The operator is an enum, written bare; the rest in a fixed order.
		for _, k := range []string{"operator", "path", "operands", "valueText", "valueBoolean", "valueInt", "valueNumber", "valueDate", "valueTextArray", "valueIntArray", "valueNumberArray", "valueBooleanArray"} {
			x, ok := v[k]
			if !ok {
				continue
			}
			if !first {
				b.WriteByte(',')
			}
			first = false
			// GraphQL takes a list where REST has valueTextArray.
			b.WriteString(strings.TrimSuffix(k, "Array"))
			b.WriteByte(':')
			if k == "operator" {
				b.WriteString(x.(string))
				continue
			}
			if err := gqlValue(b, x, depth+1); err != nil {
				return err
			}
		}
		b.WriteByte('}')
	case []any:
		b.WriteByte('[')
		for i, x := range v {
			if i > 0 {
				b.WriteByte(',')
			}
			if err := gqlValue(b, x, depth+1); err != nil {
				return err
			}
		}
		b.WriteByte(']')
	case float64:
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return fmt.Errorf("weaviate: cannot send %v", v)
		}
		b.WriteString(strconv.FormatFloat(v, 'g', -1, 64))
	default:
		// strings, bools, ints and the typed arrays: JSON is GraphQL here.
		// json.Marshal refuses NaN and the infinities.
		j, err := json.Marshal(v)
		if err != nil {
			return fmt.Errorf("weaviate: %w", err)
		}
		b.Write(j)
	}
	return nil
}

// GraphQLError is a GraphQL query Weaviate answered with errors.
type GraphQLError struct {
	Messages []string
}

func (e *GraphQLError) Error() string {
	return "weaviate: GraphQL: " + strings.Join(e.Messages, "; ")
}

// GraphQL runs a GraphQL query and returns its data.
func (c *Client) GraphQL(ctx context.Context, query string, variables map[string]any) (json.RawMessage, error) {
	var out struct {
		Data   json.RawMessage `json:"data"`
		Errors []struct {
			Message string `json:"message"`
		} `json:"errors"`
	}
	body := map[string]any{"query": query}
	if variables != nil {
		body["variables"] = variables
	}
	if err := c.do(ctx, http.MethodPost, "/v1/graphql", nil, body, &out); err != nil {
		return nil, err
	}
	if len(out.Errors) > 0 {
		e := &GraphQLError{}
		for _, m := range out.Errors {
			e.Messages = append(e.Messages, m.Message)
		}
		return nil, e
	}
	return out.Data, nil
}

// NearVector searches near a vector.
type NearVector struct {
	Vector []float32
	// Distance or Certainty, if set, bound how far a hit may be.
	Distance  *float64
	Certainty *float64
	// TargetVectors names the named vector to search.
	TargetVectors []string
}

// NearObject searches near an object's vector.
type NearObject struct {
	ID            string
	Distance      *float64
	TargetVectors []string
}

// BM25 is a keyword search.
type BM25 struct {
	Query string
	// Properties limits the search to these properties, each with an
	// optional boost such as title^2.
	Properties []string
}

// Hybrid blends keyword and vector search.
type Hybrid struct {
	Query string
	// Alpha weighs vector search against keyword search: 1 is all vector,
	// 0 all keyword; nil is Weaviate's default, 0.75.
	Alpha *float64
	// Vector, if set, is the vector to search with; otherwise the class's
	// vectorizer makes one from Query.
	Vector        []float32
	Properties    []string
	TargetVectors []string
	// FusionType is rankedFusion or relativeScoreFusion.
	FusionType string
}

// GetRequest is a search of one class.
type GetRequest struct {
	Class string
	// Properties are the properties to return.
	Properties []string
	// Additional are the extra fields to return, such as distance,
	// certainty, score, explainScore and vector; the id is always
	// returned.
	Additional []string

	// At most one of these.
	NearVector *NearVector
	NearObject *NearObject
	BM25       *BM25
	Hybrid     *Hybrid

	Where  *Where
	Limit  int
	Offset int
	// After is the id to page after, without a search.
	After string
	// Autocut cuts the results at the nth jump in score.
	Autocut int
	Tenant  string
}

func quoteGQL(s string) string {
	j, _ := json.Marshal(s)
	return string(j)
}

func floatsGQL(b *strings.Builder, v []float32) error {
	b.WriteByte('[')
	for i, f := range v {
		if math.IsNaN(float64(f)) || math.IsInf(float64(f), 0) {
			return fmt.Errorf("weaviate: a vector holds %v", f)
		}
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return nil
}

func stringsGQL(b *strings.Builder, key string, v []string) {
	if len(v) == 0 {
		return
	}
	b.WriteString(key + ":[")
	for i, s := range v {
		if i > 0 {
			b.WriteByte(',')
		}
		b.WriteString(quoteGQL(s))
	}
	b.WriteString("] ")
}

func floatArg(b *strings.Builder, key string, v *float64) error {
	if v == nil {
		return nil
	}
	if math.IsNaN(*v) || math.IsInf(*v, 0) {
		return fmt.Errorf("weaviate: %s is %v", key, *v)
	}
	b.WriteString(key + ":" + strconv.FormatFloat(*v, 'g', -1, 64) + " ")
	return nil
}

// query writes the GraphQL query of a GetRequest.
func (r *GetRequest) query() (string, error) {
	if err := name("class", r.Class); err != nil {
		return "", err
	}
	var args strings.Builder
	searches := 0
	if v := r.NearVector; v != nil {
		searches++
		args.WriteString("nearVector:{vector:")
		if err := floatsGQL(&args, v.Vector); err != nil {
			return "", err
		}
		args.WriteByte(' ')
		if err := floatArg(&args, "distance", v.Distance); err != nil {
			return "", err
		}
		if err := floatArg(&args, "certainty", v.Certainty); err != nil {
			return "", err
		}
		stringsGQL(&args, "targetVectors", v.TargetVectors)
		args.WriteString("} ")
	}
	if o := r.NearObject; o != nil {
		searches++
		if err := uuid(o.ID); err != nil {
			return "", err
		}
		args.WriteString("nearObject:{id:" + quoteGQL(o.ID) + " ")
		if err := floatArg(&args, "distance", o.Distance); err != nil {
			return "", err
		}
		stringsGQL(&args, "targetVectors", o.TargetVectors)
		args.WriteString("} ")
	}
	if k := r.BM25; k != nil {
		searches++
		args.WriteString("bm25:{query:" + quoteGQL(k.Query) + " ")
		stringsGQL(&args, "properties", k.Properties)
		args.WriteString("} ")
	}
	if h := r.Hybrid; h != nil {
		searches++
		args.WriteString("hybrid:{query:" + quoteGQL(h.Query) + " ")
		if err := floatArg(&args, "alpha", h.Alpha); err != nil {
			return "", err
		}
		if h.Vector != nil {
			args.WriteString("vector:")
			if err := floatsGQL(&args, h.Vector); err != nil {
				return "", err
			}
			args.WriteByte(' ')
		}
		stringsGQL(&args, "properties", h.Properties)
		stringsGQL(&args, "targetVectors", h.TargetVectors)
		if h.FusionType != "" {
			if err := name("fusion type", h.FusionType); err != nil {
				return "", err
			}
			args.WriteString("fusionType:" + h.FusionType + " ")
		}
		args.WriteString("} ")
	}
	if searches > 1 {
		return "", fmt.Errorf("weaviate: a GetRequest has one search at most")
	}
	if r.Where != nil {
		args.WriteString("where:")
		if err := r.Where.graphql(&args); err != nil {
			return "", err
		}
		args.WriteByte(' ')
	}
	if r.Limit > 0 {
		args.WriteString("limit:" + strconv.Itoa(r.Limit) + " ")
	}
	if r.Offset > 0 {
		args.WriteString("offset:" + strconv.Itoa(r.Offset) + " ")
	}
	if r.After != "" {
		if err := uuid(r.After); err != nil {
			return "", err
		}
		args.WriteString("after:" + quoteGQL(r.After) + " ")
	}
	if r.Autocut > 0 {
		args.WriteString("autocut:" + strconv.Itoa(r.Autocut) + " ")
	}
	if r.Tenant != "" {
		args.WriteString("tenant:" + quoteGQL(r.Tenant) + " ")
	}
	var q strings.Builder
	q.WriteString("{Get{" + r.Class)
	if args.Len() > 0 {
		q.WriteString("(" + strings.TrimSpace(args.String()) + ")")
	}
	q.WriteString("{")
	for _, p := range r.Properties {
		if err := name("property", p); err != nil {
			return "", err
		}
		q.WriteString(p + " ")
	}
	q.WriteString("_additional{id")
	for _, a := range r.Additional {
		if err := name("additional field", a); err != nil {
			return "", err
		}
		if a != "id" {
			q.WriteString(" " + a)
		}
	}
	q.WriteString("}}}}")
	return q.String(), nil
}

// Search runs a GetRequest and returns the objects it finds, best first.
// Properties are as JSON has them, numbers as json.Number; the id and
// vector come out of _additional into the Object, and the rest of it is
// Additional, numbers as float64.
func (c *Client) Search(ctx context.Context, r GetRequest) ([]Object, error) {
	q, err := r.query()
	if err != nil {
		return nil, err
	}
	data, err := c.GraphQL(ctx, q, nil)
	if err != nil {
		return nil, err
	}
	var out struct {
		Get map[string][]map[string]any `json:"Get"`
	}
	dec := json.NewDecoder(strings.NewReader(string(data)))
	dec.UseNumber()
	if err := dec.Decode(&out); err != nil {
		return nil, fmt.Errorf("weaviate: decoding the response: %w", err)
	}
	rows := out.Get[r.Class]
	objs := make([]Object, len(rows))
	for i, row := range rows {
		obj := Object{Class: r.Class, Properties: map[string]any{}, Tenant: r.Tenant}
		for k, v := range row {
			if k != "_additional" {
				obj.Properties[k] = v
				continue
			}
			add, _ := v.(map[string]any)
			for ak, av := range add {
				switch ak {
				case "id":
					obj.ID, _ = av.(string)
				case "vector":
					obj.Vector = toFloats(av)
				default:
					if obj.Additional == nil {
						obj.Additional = map[string]any{}
					}
					obj.Additional[ak] = toFloat(av)
				}
			}
		}
		objs[i] = obj
	}
	return objs, nil
}

func toFloats(v any) []float32 {
	items, ok := v.([]any)
	if !ok {
		return nil
	}
	out := make([]float32, len(items))
	for i, x := range items {
		if n, ok := x.(json.Number); ok {
			f, _ := strconv.ParseFloat(string(n), 32)
			out[i] = float32(f)
		}
	}
	return out
}

// toFloat turns a json.Number into a float64, and a string holding one,
// as Weaviate sends scores, too.
func toFloat(v any) any {
	switch x := v.(type) {
	case json.Number:
		if f, err := strconv.ParseFloat(string(x), 64); err == nil {
			return f
		}
	case string:
		if f, err := strconv.ParseFloat(x, 64); err == nil {
			return f
		}
	}
	return v
}

// Count counts a class's objects, or those a filter matches.
func (c *Client) Count(ctx context.Context, class string, where *Where, tenant string) (int64, error) {
	if err := name("class", class); err != nil {
		return 0, err
	}
	var args strings.Builder
	if where != nil {
		args.WriteString("where:")
		if err := where.graphql(&args); err != nil {
			return 0, err
		}
		args.WriteByte(' ')
	}
	if tenant != "" {
		args.WriteString("tenant:" + quoteGQL(tenant))
	}
	q := "{Aggregate{" + class
	if args.Len() > 0 {
		q += "(" + strings.TrimSpace(args.String()) + ")"
	}
	q += "{meta{count}}}}"
	data, err := c.GraphQL(ctx, q, nil)
	if err != nil {
		return 0, err
	}
	var out struct {
		Aggregate map[string][]struct {
			Meta struct {
				Count int64 `json:"count"`
			} `json:"meta"`
		} `json:"Aggregate"`
	}
	if err := json.Unmarshal(data, &out); err != nil {
		return 0, fmt.Errorf("weaviate: decoding the response: %w", err)
	}
	rows := out.Aggregate[class]
	if len(rows) == 0 {
		return 0, nil
	}
	return rows[0].Meta.Count, nil
}
