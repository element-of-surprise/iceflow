package model

import (
	"slices"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestFieldListOrder compares validation of every four-component list over four user IDs to set membership.
// Even a rejected, out-of-order key retains its original component order.
func TestFieldListOrder(t *testing.T) {
	t.Parallel()
	for mask := range 256 {
		var ids [4]int32
		seen := map[int32]bool{}
		for i := range ids {
			ids[i] = 1 + int32((mask>>(2*i))&3)
			seen[ids[i]] = true
		}
		original := ids
		wantErr := len(seen) != len(ids)
		if err := validFieldList(ids[:]); (err != nil) != wantErr || ids != original {
			t.Fatalf("input %v: got %v, err %v; want original order and error=%t", original, ids, err, wantErr)
		}
	}
}

// BenchmarkOrderedFieldList measures validation alone, not freezing or schema hydration.
func BenchmarkOrderedFieldList(b *testing.B) {
	for _, order := range []string{"ascending", "descending", "first-moved-to-end", "last-moved-to-end-descending"} {
		b.Run(order, func(b *testing.B) {
			ids := make([]int32, 4096)
			for i := range ids {
				ids[i] = int32(i + 1)
			}
			if order == "descending" || order == "last-moved-to-end-descending" {
				slices.Reverse(ids)
			}
			if order == "first-moved-to-end" || order == "last-moved-to-end-descending" {
				first := ids[0]
				copy(ids, ids[1:])
				ids[len(ids)-1] = first
			}
			b.ReportAllocs()
			for b.Loop() {
				if err := validFieldList(ids); err != nil {
					b.Fatal(err)
				}
			}
		})
	}
}

// TestFreezeCancellation schedules cancellation before copying and during normalization. Neither case may expose
// a normalized value or alter caller-owned input; callers must be able to distinguish cancellation from invalid input.
func TestFreezeCancellation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		before bool
	}{
		{"Error: canceled before copying", true},
		{"Error: canceled while normalizing the private copy", false},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		if test.before {
			cancel()
		}
		wire := &pb.TableIdentifier{Name: "original"}
		called := false
		got, err := ownValidated(ctx, wire, func(owned *pb.TableIdentifier) error {
			called = true
			owned.Name = "changed"
			cancel()
			return nil
		})
		cancel()
		if got != nil || errors.Type(errors.Details(err).GetKind()) != errors.TypeCanceled || called == test.before || wire.Name != "original" {
			t.Fatalf("%s: got %v, validated %t, input %q, err %v", test.name, got, called, wire.Name, err)
		}
	}
}
