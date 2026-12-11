// Copyright 2014 The Cayley Authors. All rights reserved.
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

package shape_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/cayleygraph/cayley/graph"
	"github.com/cayleygraph/cayley/graph/graphmock"
	"github.com/cayleygraph/cayley/graph/iterator"
	"github.com/cayleygraph/cayley/graph/refs"
	. "github.com/cayleygraph/cayley/query/shape"
	"github.com/cayleygraph/quad"
)

func intVal(v int) refs.Ref {
	return graphmock.IntVal(v)
}

var _ Optimizer = ValLookup(nil)
var _ graph.QuadStore = ValLookup(nil)

type ValLookup map[quad.Value]refs.Ref

func (qs ValLookup) OptimizeShape(ctx context.Context, s Shape) (Shape, bool) {
	return s, false // emulate dumb quad store
}
func (qs ValLookup) ValueOf(v quad.Value) (refs.Ref, error) {
	return qs[v], nil
}

func (ValLookup) NewQuadWriter() (quad.WriteCloser, error) {
	panic("not implemented")
}
func (ValLookup) ApplyDeltas(_ []graph.Delta, _ graph.IgnoreOpts) error {
	panic("not implemented")
}
func (ValLookup) Quad(_ refs.Ref) (quad.Quad, error) {
	panic("not implemented")
}
func (ValLookup) QuadIterator(_ quad.Direction, _ refs.Ref) iterator.Shape {
	panic("not implemented")
}
func (ValLookup) QuadIteratorSize(ctx context.Context, d quad.Direction, val refs.Ref) (refs.Size, error) {
	panic("not implemented")
}
func (ValLookup) NodesAllIterator() iterator.Shape {
	panic("not implemented")
}
func (ValLookup) QuadsAllIterator() iterator.Shape {
	panic("not implemented")
}
func (ValLookup) NameOf(_ refs.Ref) (quad.Value, error) {
	panic("not implemented")
}
func (ValLookup) Stats(ctx context.Context, exact bool) (graph.Stats, error) {
	panic("not implemented")
}
func (ValLookup) Close() error {
	panic("not implemented")
}
func (ValLookup) QuadDirection(_ refs.Ref, _ quad.Direction) (refs.Ref, error) {
	panic("not implemented")
}
func (ValLookup) Type() string {
	panic("not implemented")
}

func emptySet() Shape {
	return NodesFrom{
		Dir: quad.Predicate,
		Quads: Intersect{Quads{
			{Dir: quad.Object,
				Values: Lookup{quad.IRI("not-existent")},
			},
		}},
	}
}

var optimizeCases = []struct {
	name   string
	from   Shape
	expect Shape
	opt    bool
	qs     ValLookup
}{
	{
		name:   "all",
		from:   AllNodes{},
		opt:    false,
		expect: AllNodes{},
	},
	{
		name: "page min limit",
		from: Page{
			Limit: 5,
			From: Page{
				Limit: 3,
				From:  AllNodes{},
			},
		},
		opt: true,
		expect: Page{
			Limit: 3,
			From:  AllNodes{},
		},
	},
	{
		name: "page skip and limit",
		from: Page{
			Skip: 3, Limit: 3,
			From: Page{
				Skip: 2, Limit: 5,
				From: AllNodes{},
			},
		},
		opt: true,
		expect: Page{
			Skip: 5, Limit: 2,
			From: AllNodes{},
		},
	},
	{
		name:   "intersect tagged all",
		from:   Intersect{Save{Tags: []string{"id"}, From: AllNodes{}}},
		opt:    true,
		expect: Save{Tags: []string{"id"}, From: AllNodes{}},
	},
	{
		name: "intersect quads and lookup resolution",
		from: Intersect{
			Quads{
				{Dir: quad.Subject, Values: Lookup{quad.IRI("bob")}},
			},
			Quads{
				{Dir: quad.Object, Values: Lookup{quad.IRI("alice")}},
			},
		},
		opt: true,
		expect: Quads{
			{Dir: quad.Subject, Values: Fixed{intVal(1)}},
			{Dir: quad.Object, Values: Fixed{intVal(2)}},
		},
		qs: ValLookup{
			quad.IRI("bob"):   intVal(1),
			quad.IRI("alice"): intVal(2),
		},
	},
	{
		name: "intersect nodes, remove all, join intersects",
		from: Intersect{
			AllNodes{},
			NodesFrom{Dir: quad.Subject, Quads: Quads{}},
			Intersect{
				Lookup{quad.IRI("alice")},
				Unique{NodesFrom{Dir: quad.Object, Quads: Quads{}}},
			},
		},
		opt: true,
		expect: Intersect{
			Fixed{intVal(1)},
			QuadsAction{Result: quad.Subject},
			Unique{QuadsAction{Result: quad.Object}},
		},
		qs: ValLookup{
			quad.IRI("alice"): intVal(1),
		},
	},
	{
		name: "push Save out of intersect",
		from: Intersect{
			Save{
				Tags: []string{"id"},
				From: NodesFrom{Dir: quad.Subject, Quads: Quads{}},
			},
			Unique{NodesFrom{Dir: quad.Object, Quads: Quads{}}},
		},
		opt: true,
		expect: Save{
			Tags: []string{"id"},
			From: Intersect{
				QuadsAction{Result: quad.Subject},
				Unique{QuadsAction{Result: quad.Object}},
			},
		},
	},
	{
		name: "collapse empty set",
		from: Intersect{Quads{
			{Dir: quad.Subject, Values: Union{
				Unique{emptySet()},
			}},
		}},
		opt:    true,
		expect: Null{},
	},
	{ // remove "all nodes" in intersect, merge Fixed and order them first
		name: "remove all in intersect and reorder",
		from: Intersect{
			AllNodes{},
			Fixed{intVal(1), intVal(2)},
			Save{From: AllNodes{}, Tags: []string{"all"}},
			Fixed{intVal(2)},
		},
		opt: true,
		expect: Save{
			From: Intersect{
				Fixed{intVal(1), intVal(2)},
				Fixed{intVal(2)},
			},
			Tags: []string{"all"},
		},
	},
	{
		name: "remove HasA-LinksTo pairs",
		from: NodesFrom{
			Dir: quad.Subject,
			Quads: Quads{{
				Dir:    quad.Subject,
				Values: Fixed{intVal(1)},
			}},
		},
		opt:    true,
		expect: Fixed{intVal(1)},
	},
	{ // pop fixed tags to the top of the tree
		name: "pop fixed tags",
		from: NodesFrom{Dir: quad.Subject, Quads: Quads{
			QuadFilter{Dir: quad.Predicate, Values: Intersect{
				FixedTags{
					Tags: map[string]refs.Ref{"foo": intVal(1)},
					On: NodesFrom{Dir: quad.Subject,
						Quads: Quads{
							QuadFilter{Dir: quad.Object, Values: FixedTags{
								Tags: map[string]refs.Ref{"bar": intVal(2)},
								On:   Fixed{intVal(3)},
							}},
						},
					},
				},
			}},
		}},
		opt: true,
		expect: FixedTags{
			Tags: map[string]refs.Ref{"foo": intVal(1), "bar": intVal(2)},
			On: NodesFrom{Dir: quad.Subject, Quads: Quads{
				QuadFilter{Dir: quad.Predicate, Values: QuadsAction{
					Result: quad.Subject,
					Filter: map[quad.Direction]refs.Ref{quad.Object: intVal(3)},
				}},
			}},
		},
	},
	{ // remove optional empty set from intersect
		name: "remove optional empty set",
		from: IntersectOpt{
			Sub: Intersect{
				AllNodes{},
				Save{From: AllNodes{}, Tags: []string{"all"}},
				Fixed{intVal(2)},
			},
			Opt: []Shape{Save{
				From: emptySet(),
				Tags: []string{"name"},
			}},
		},
		opt: true,
		expect: Save{
			From: Fixed{intVal(2)},
			Tags: []string{"all"},
		},
	},
	{ // push fixed node from intersect into nodes.quads
		name: "push fixed into nodes.quads",
		from: Intersect{
			Fixed{intVal(1)},
			NodesFrom{
				Dir: quad.Subject,
				Quads: Quads{
					{Dir: quad.Predicate, Values: Fixed{intVal(2)}},
					{
						Dir: quad.Object,
						Values: NodesFrom{
							Dir: quad.Subject,
							Quads: Quads{
								{Dir: quad.Predicate, Values: Fixed{intVal(2)}},
							},
						},
					},
				},
			},
		},
		opt: true,
		expect: NodesFrom{
			Dir: quad.Subject,
			Quads: Quads{
				{Dir: quad.Subject, Values: Fixed{intVal(1)}},
				{Dir: quad.Predicate, Values: Fixed{intVal(2)}},
				{
					Dir: quad.Object,
					Values: QuadsAction{
						Result: quad.Subject,
						Filter: map[quad.Direction]refs.Ref{
							quad.Predicate: intVal(2),
						},
					},
				},
			},
		},
	},
	{
		name: "all optional",
		from: Intersect{IntersectOpt{
			Sub: Intersect{
				Save{Tags: []string{"id"}, From: AllNodes{}},
			},
			Opt: []Shape{
				NodesFrom{Dir: quad.Subject, Quads: Quads{
					QuadFilter{Dir: quad.Object, Values: Save{Tags: []string{"status"}, From: AllNodes{}}},
					QuadFilter{Dir: quad.Predicate, Values: Fixed{intVal(1)}},
				}},
			},
		}},
		opt: true,
		expect: Save{
			Tags: []string{"id"},
			From: IntersectOpt{
				Sub: Intersect{AllNodes{}},
				Opt: []Shape{
					QuadsAction{Result: quad.Subject,
						Save:   map[quad.Direction][]string{quad.Object: {"status"}},
						Filter: map[quad.Direction]refs.Ref{quad.Predicate: intVal(1)},
					},
				},
			},
		},
	},
	{
		name: "except non-existent lookup",
		qs:   ValLookup{},
		from: Except{
			From:    AllNodes{},
			Exclude: Lookup{quad.IRI("foo")},
		},
		opt:    true,
		expect: AllNodes{},
	},
	{
		name: "except non-existent lookup from fixed",
		qs:   ValLookup{},
		from: Except{
			From:    Fixed{intVal(1)},
			Exclude: Lookup{quad.IRI("foo")},
		},
		opt:    true,
		expect: Fixed{intVal(1)},
	},
	{
		name: "except from non-existent lookup",
		qs:   ValLookup{},
		from: Except{
			From:    Lookup{quad.IRI("foo")},
			Exclude: Fixed{intVal(1)},
		},
		opt:    true,
		expect: Null{},
	},
	{
		name:   "except nil from and nil exclude",
		from:   Except{},
		opt:    true,
		expect: AllNodes{},
	},
}

func TestOptimize(t *testing.T) {
	for _, c := range optimizeCases {
		t.Run(c.name, func(t *testing.T) {
			qs := c.qs
			got, opt := Optimize(context.TODO(), c.from, qs)
			assert.Equal(t, c.expect, got)
			assert.Equal(t, c.opt, opt)
		})
	}
}

func TestWalk(t *testing.T) {
	var s Shape = NodesFrom{
		Dir: quad.Subject,
		Quads: Quads{
			{Dir: quad.Subject, Values: Fixed{intVal(1)}},
			{Dir: quad.Predicate, Values: Fixed{intVal(2)}},
			{
				Dir: quad.Object,
				Values: QuadsAction{
					Result: quad.Subject,
					Filter: map[quad.Direction]refs.Ref{
						quad.Predicate: intVal(2),
					},
				},
			},
		},
	}
	var types []string
	Walk(s, func(s Shape) bool {
		types = append(types, reflect.TypeOf(s).String())
		return true
	})
	require.Equal(t, []string{
		"shape.NodesFrom",
		"shape.Quads",
		"shape.Fixed",
		"shape.Fixed",
		"shape.QuadsAction",
	}, types)
}
