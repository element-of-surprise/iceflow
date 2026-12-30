package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// TestPoolRoom checks all three balances at the exact root version read. A settled allocation keeps its
// final charge but no pending envelope; a late refusal must not return any of the earlier deductions.
func TestPoolRoom(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		last    int64
		wantErr bool
	}{
		{"Success: settled and outstanding allocations", 7, false},
		{"Error: last pending allocation exceeds remaining byte envelopes", 15, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		s := &hpStore{objects: map[string]hpObject{}}
		p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, 80)
		if err != nil {
			t.Fatal(err)
		}
		r := &dispatch.ScopeCells{FormatVersion: 1, Account: hpScope.Account, Container: hpScope.Container, Prefix: hpScope.Prefix,
			Capacity: 80, PendingOperations: proto.Uint32(4), PendingBytes: proto.Int64(25),
			Allocations: []*dispatch.CellAllocation{
				{Transaction: strings.Repeat("1", 64), Capacity: 11},
				{Transaction: strings.Repeat("2", 64), Capacity: 18, FinalCharge: 5},
				{Transaction: strings.Repeat("3", 64), Capacity: test.last},
			}}
		raw, err := r.MarshalVT()
		if err != nil {
			t.Fatal(err)
		}
		version := s.set(p.root, raw)
		got, tag, room, err := p.loadRoom(ctx)
		if s.reads != 1 || s.other != 0 {
			t.Errorf("%s: unexpected I/O: %d reads, %d other", test.name, s.reads, s.other)
		}
		if test.wantErr {
			// A corrupt persisted budget must not give an admission caller even a partial balance or CAS version.
			if diff := bcCheckErr(err, true, errors.TypeCorruptMetadata, true); diff != "" || got != nil || tag != "" || room != (poolRoom{}) {
				t.Errorf("%s: partial root %t, tag %q, room %+v: %s", test.name, got != nil, tag, room, diff)
			}
		} else if err != nil || tag != version || !proto.Equal(got, r) || room != (poolRoom{free: 57, operations: 2, bytes: 7}) {
			t.Errorf("%s: root matches %t, tag %q, room %+v: %v", test.name, proto.Equal(got, r), tag, room, err)
		}
	}
}
