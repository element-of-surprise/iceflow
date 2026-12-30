package catalog_test

import (
	"bytes"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestMatchWriterEvidence checks the two control bodies independently and forbids partial references.
func TestMatchWriterEvidence(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		change  func(*pcTx, []byte, []byte)
		wantErr bool
		kind    errors.Type
	}{
		{name: "Success: both original bodies present"},
		{name: "Error: first body differs", change: func(_ *pcTx, i, _ []byte) { i[0] ^= 1 }, wantErr: true, kind: errors.TypeAlreadyExists},
		{name: "Error: second body differs", change: func(_ *pcTx, _, v []byte) { v[0] ^= 1 }, wantErr: true, kind: errors.TypeAlreadyExists},
		{name: "Error: missing second body", change: func(x *pcTx, _, _ []byte) {
			x.e.fb.remove(x.dir() + "validation.pb")
		}, wantErr: true, kind: errors.TypeNotFound},
		{name: "Error: stored digest disagrees with second body", change: func(x *pcTx, _, v []byte) {
			bad := bytes.Clone(v)
			bad[0] ^= 1
			x.e.fb.corrupt(x.dir()+"validation.pb", bad)
		}, wantErr: true, kind: errors.TypeObjectUnavailable},
	}
	for _, test := range tests {
		x := pcWriter(t)
		i, _ := x.e.fb.object(x.dir() + "objects.pb")
		v, _ := x.e.fb.object(x.dir() + "validation.pb")
		if test.change != nil {
			test.change(x, i.Data, v.Data)
		}
		mark := len(x.e.fb.events())
		got, err := x.p.s.MatchWriterEvidence(t.Context(), x.pinned.Registration, i.Data, v.Data)
		if (err != nil) != test.wantErr || cwReadsOnly(x.e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: unexpected result or mutation: %v", test.name, err)
		}
		if test.wantErr {
			if fakeTypeOf(err) != test.kind || got != (catalog.WriterEvidence{}) {
				t.Fatalf("%s: partial references or wrong refusal: %+v, %v", test.name, got, err)
			}
		} else if got.Inventory != x.inventory || got.Validation != x.validation {
			t.Fatalf("%s: observed other references: %+v", test.name, got)
		}
	}
}
