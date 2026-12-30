//go:build iceflow_duckdb_interop && iceflow_iceberg_interop

package catalog_test

import (
	"slices"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// TestProtectedPairBytes checks the intermediate images before a final DELETE could bring them back under budget.
func TestProtectedPairBytes(t *testing.T) {
	t.Parallel()
	ctx, f, w := cascadeFixture(t, "pair-bytes")
	principal, err := auth.Principal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	left, right := w.WriteSet[0], ccIdent(f.Child)
	w.WriteSet = []*pb.TableIdentifier{left, right}
	assign := func(target *pb.TableIdentifier, n int) *pb.Operation {
		lit := &pb.Scalar{Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_STRING), Value: &pb.Scalar_Text{Text: strings.Repeat("x", n)}}
		return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: target,
			Assignments: []*pb.Assignment{{FieldId: 2, Value: &pb.Expression{Node: &pb.Expression_Literal{Literal: lit}}}}}}}
	}
	for _, test := range []struct {
		name    string
		width   int
		wantErr bool
	}{
		{"Success: both enlarged tables fit before the delete", 60 * sizes.KiB, false},
		{"Error: both tables fit alone but overflow together before the delete", 64 * sizes.KiB, true},
	} {
		w.Operations = []*pb.Operation{assign(left, test.width), assign(right, 64*sizes.KiB),
			{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: left}}}}
		f.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := integrity.PreviewPairMixed(ctx, f.Source, f.Inventory)
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeResourceExhausted || got != ([2]model.Batch{}) {
				t.Fatal(test.name, "wrong refusal or partial result", err)
			}
			continue
		}
		if err != nil || got[0].NumRows() != 0 || got[1].NumRows() != 32 {
			t.Fatal(test.name, "wrong final images", err)
		}
	}
}

// TestProtectedPairUpdates alternates targets, reads earlier edits on both, and checks that a late constraint
// failure exposes neither image. The fixture has a primary key on items and no constraint on orders.
func TestProtectedPairUpdates(t *testing.T) {
	t.Parallel()
	ctx, f, w := cascadeFixture(t, "ordered")
	principal, err := auth.Principal(ctx)
	if err != nil {
		t.Fatal(err)
	}

	items := w.WriteSet[0]
	orders := &pb.TableIdentifier{Namespace: f.Child.Namespace(), Name: f.Child.Name()}
	w.WriteSet = []*pb.TableIdentifier{items, orders}
	update := func(table *pb.TableIdentifier, predicate *pb.Expression, to int64) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: table, Predicate: predicate,
			Assignments: []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(to)}}}}}
	}
	equal := func(n int64) *pb.Expression {
		return codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(n))
	}
	tests := []struct {
		name string
		last *pb.Operation
		want errors.Type
	}{
		{"Success: both predicates see the preceding private updates", update(items, equal(5), 8), 0},
		{"Error: duplicate on items after orders was already changed", update(items, equal(5), 2), errors.TypeConstraintViolation},
		{"Error: final UPDATE names a third undeclared table", update(&pb.TableIdentifier{Namespace: "sales", Name: "third"}, equal(5), 8), errors.TypeUnsupportedOperation},
	}
	for _, test := range tests {
		w.Operations = []*pb.Operation{update(orders, nil, 6), update(items, equal(1), 5), update(orders, equal(6), 9), test.last}
		f.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := integrity.PreviewPairUpdates(ctx, f.Source, f.Inventory)
		if test.want != 0 {
			if fakeTypeOf(err) != test.want || got != ([2]model.Batch{}) {
				t.Fatal(test.name, "wrong error or partial images", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		for i, want := range [][]int64{{2, 8}, {9, 9, 9, 9}} {
			var values []int64
			for _, row := range got[i].Wire().Rows {
				values = append(values, row.Values[0].GetInteger())
			}
			slices.Sort(values)
			if !slices.Equal(values, want) {
				t.Fatalf("%s: image %d got %v, want %v", test.name, i, values, want)
			}
		}
	}
}

// TestProtectedPairTiming distinguishes statement-end and transaction-end uniqueness while an edit to the
// other writer separates the violation from its repair. Neither image may escape either kind of refusal.
func TestProtectedPairTiming(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name, profile string
		remove        int64
		wantErr       bool
	}{
		{"Success: deferred duplicate removed after a peer edit", "pair-deferred", 5, false},
		{"Error: initially immediate duplicate cannot await the same repair", "ordered", 5, true},
		{"Error: deferred duplicate remains after a peer edit", "pair-deferred", 6, true},
	} {
		ctx, f, w := cascadeFixture(t, test.profile)
		p, err := auth.Principal(ctx)
		if err != nil {
			t.Fatal(err)
		}
		items, orders := w.WriteSet[0], ccIdent(f.Child)
		w.WriteSet = []*pb.TableIdentifier{items, orders}
		update := func(table *pb.TableIdentifier, n int64) *pb.Operation {
			return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: table,
				Assignments: []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(n)}}}}}
		}
		w.Operations = []*pb.Operation{update(items, 5), update(orders, 9), {Operation: &pb.Operation_Delete{
			Delete: &pb.Delete{Table: items, Predicate: codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(test.remove))},
		}}}
		f.Source.Request, err = model.FreezeRequest(ctx, p, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		got, err := integrity.PreviewPairMixed(ctx, f.Source, f.Inventory)
		if test.wantErr {
			if fakeTypeOf(err) != errors.TypeConstraintViolation || got != ([2]model.Batch{}) {
				t.Fatal(test.name, "wrong refusal or partial images", err)
			}
			continue
		}
		if err != nil || got[0].NumRows() != 0 || got[1].NumRows() != 4 {
			t.Fatal(test.name, "wrong repaired images", err)
		}
		for _, row := range got[1].Wire().Rows {
			if row.Values[0].GetInteger() != 9 {
				t.Fatal(test.name, "peer edit was lost")
			}
		}
	}
}

// TestProtectedPairUpdatesFK refuses a two-target UPDATE whose assignments would require referential actions.
func TestProtectedPairUpdatesFK(t *testing.T) {
	t.Parallel()
	ctx, f, w := cascadeFixture(t, "scalar")
	principal, err := auth.Principal(ctx)
	if err != nil {
		t.Fatal(err)
	}

	peer := &pb.TableIdentifier{Namespace: f.Child.Namespace(), Name: f.Child.Name()}
	w.WriteSet = append(w.WriteSet, peer)
	w.Operations[0].GetUpdate().Assignments = []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(7)}}
	op := w.Operations[0].CloneVT()
	op.GetUpdate().Table = peer
	w.Operations = append(w.Operations, op)
	f.Source.Request, err = model.FreezeRequest(ctx, principal, w)
	if err != nil {
		t.Fatal(err)
	}
	got, err := integrity.PreviewPairUpdates(ctx, f.Source, f.Inventory)
	if fakeTypeOf(err) != errors.TypeUnsupportedOperation || got != ([2]model.Batch{}) {
		t.Fatal("FK participant yielded a local pair image", err)
	}
}

// TestProtectedPairMixed deletes by an earlier UPDATE value on each target, then updates only the survivors.
// A late deferred key failure must not leak the other table's already-computed survivors.
func TestProtectedPairMixed(t *testing.T) {
	t.Parallel()
	ctx, f, w := cascadeFixture(t, "ordered")
	principal, err := auth.Principal(ctx)
	if err != nil {
		t.Fatal(err)
	}
	items := w.WriteSet[0]
	orders := &pb.TableIdentifier{Namespace: f.Child.Namespace(), Name: f.Child.Name()}
	w.WriteSet = []*pb.TableIdentifier{items, orders}
	equal := func(n int64) *pb.Expression {
		return codecCall(pb.Function_FUNCTION_EQUAL, codecColumn(1), cascadeLiteral(n))
	}
	update := func(t *pb.TableIdentifier, pred *pb.Expression, n int64) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Update{Update: &pb.Update{Table: t, Predicate: pred,
			Assignments: []*pb.Assignment{{FieldId: 1, Value: cascadeLiteral(n)}}}}}
	}
	del := func(t *pb.TableIdentifier, n int64) *pb.Operation {
		return &pb.Operation{Operation: &pb.Operation_Delete{Delete: &pb.Delete{Table: t, Predicate: equal(n)}}}
	}
	for _, test := range []struct {
		name       string
		deleteItem int64
		wantErr    bool
	}{
		{"Success: both deletes see preceding target edits", 8, false},
		{"Error: missed DELETE leaves two items for the final constant assignment", 99, true},
	} {
		w.Operations = []*pb.Operation{update(items, equal(1), 8), update(orders, equal(2), 5), del(items, test.deleteItem),
			del(orders, 5), update(orders, nil, 7), update(items, nil, 9)}
		f.Source.Request, err = model.FreezeRequest(ctx, principal, w)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if _, _, ok := f.Source.Request.PairUpdates(); ok {
			t.Fatal(test.name, "mixed sequence entered UPDATE-only writer")
		}
		got, err := integrity.PreviewPairMixed(ctx, f.Source, f.Inventory)
		if test.wantErr {
			if got != ([2]model.Batch{}) || fakeTypeOf(err) != errors.TypeConstraintViolation {
				t.Fatal(test.name, "partial result or wrong refusal", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		for i, want := range [][]int64{{9}, {7, 7}} {
			var values []int64
			for _, row := range got[i].Wire().Rows {
				values = append(values, row.Values[0].GetInteger())
			}
			if !slices.Equal(values, want) {
				t.Fatal(test.name, i, values)
			}
		}
	}
}
