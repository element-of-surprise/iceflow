package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// TestClearFormatBoundary checks today's cold reader against a future-version pool and two invalid attempts to
// encode another clear in version one. The fixture starts from one confirmed clear that ordinary recovery accepts.
// Neither the synthetic unknown field nor the duplicate singular field defines a proposed wire encoding.
func TestClearFormatBoundary(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		version uint32
		field   protowire.Number
		wantErr bool
	}{
		{name: "Success: one confirmed version-one clear", version: 1},
		{name: "Error: unsupported provider version", version: 2, wantErr: true},
		{name: "Error: unknown nested clear field in version one", version: 1, field: 61, wantErr: true},
		{name: "Error: duplicate singular clear would merge in version one", version: 1, field: 8, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		f := newHPFixture(t, ctx, hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION})
		r := f.attempt.Reservation
		r.Clear = f.clear(true)
		f.root.FormatVersion = test.version
		if test.field != 0 {
			// A permissive parser would either preserve unknown bytes without charging for them, or merge the clears.
			body, err := proto.Marshal(f.clear(false))
			if err != nil {
				t.Fatal(err)
			}
			r.ProtoReflect().SetUnknown(protowire.AppendBytes(protowire.AppendTag(nil, test.field, protowire.BytesType), body))
		}
		s := &hpStore{objects: map[string]hpObject{}}
		p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, hpCapacity)
		if err != nil {
			t.Fatal(err)
		}
		f.install(t, s, p)
		var names []string
		s.onGet = func(_ *hpStore, loc string) { names = append(names, loc) }
		d := &identityDomain{pool: p}
		err = d.recover(ctx)
		if (err != nil) != test.wantErr || d.ready == test.wantErr || s.other != 0 {
			t.Errorf("TestClearFormatBoundary(%s): ready %t, non-GET requests %d, recovery: %v", test.name, d.ready, s.other, err)
			continue
		}
		if test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Details(err).GetPermanent() ||
			len(names) != 1 || names[0] != p.root) {
			t.Errorf("TestClearFormatBoundary(%s): want permanent corruption at the first root GET; reads %v, error %v",
				test.name, names, err)
		}
	}
}

// TestClearEncodingRoom checks that persisted clear evidence fits its envelope in its final observed form,
// just as enrollment requires, without changing the observation in memory.
func TestClearEncodingRoom(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		headroom int
		observed bool
		wantErr  bool
	}{
		{"Success: pending fits exactly when observed", 0, false, false},
		{"Success: confirmed fits exactly", 0, true, false},
		{"Error: pending fits now but confirmation would exceed its envelope", -1, false, true},
		{"Error: confirmed exceeds its envelope", -1, true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		f := newHPFixture(t, ctx, hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION})
		end := f.clear(true)
		end.IfMatch = `"` + strings.Repeat("x", 256) + `"`
		padding := clearLimit - test.headroom - proto.Size(end)
		end.IfMatch = `"` + strings.Repeat("x", 256+padding) + `"`
		if got := proto.Size(end); got != clearLimit-test.headroom {
			t.Fatalf("%s: wrong fixture size: %d", test.name, got)
		}
		end.Observed = test.observed
		f.attempt.Reservation.Clear = end
		err := checkAllocation(ctx, f.alloc, f.slot)
		if (err != nil) != test.wantErr || end.Observed != test.observed ||
			(test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Details(err).GetPermanent())) {
			t.Errorf("%s: observed %t, allocation check: %v", test.name, end.Observed, err)
		}
	}
}
