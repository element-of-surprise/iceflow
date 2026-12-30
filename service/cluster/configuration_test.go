package cluster

import (
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestManagerConfiguration verifies the distinction between candidate configuration and observations of live
// membership. It exercises only refusal through New and does not attempt to start a NodeHost.
func TestManagerConfiguration(t *testing.T) {
	t.Parallel()
	candidate := func(node string, replica uint64) Member {
		m := member(node, replica, 1, 0)
		m.Owner.Generation, m.Owner.Epoch = model.GenerationID{}, 0
		return m
	}
	bootstrap := candidate("seed", 1)
	local := candidate("joining", 2)
	local.RaftEndpoint = "[2001:db8::1]:7101"
	tests := []struct {
		name    string
		edit    func(*NewArgs)
		wantErr bool
	}{
		{"Success: joining candidate outside bootstrap and exact-fit Raft ceiling", nil, false},
		{"Error: typed nil catalog", func(a *NewArgs) { a.Catalog = (*catalog.Store)(nil) }, true},
		{"Error: typed nil Blob store", func(a *NewArgs) { a.Store = (*blob.Azure)(nil) }, true},
		{"Error: one byte above usable quota", func(a *NewArgs) { a.RaftBytes++ }, true},
		{"Error: wildcard advertised Raft address", func(a *NewArgs) { a.Local.RaftEndpoint = "[::]:7101" }, true},
		{"Error: live membership is not configuration", func(a *NewArgs) { a.Local.State = admin.MemberState_MEMBER_STATE_ACTIVE }, true},
		{"Error: ownership generation is not configuration", func(a *NewArgs) { a.Local.Owner.Generation = generation2 }, true},
		{"Error: no bootstrap candidates", func(a *NewArgs) { a.Members = immutable.Slice[Member]{} }, true},
		{"Error: repeated bootstrap incarnation", func(a *NewArgs) {
			other := local
			other.Owner.Incarnation = bootstrap.Owner.Incarnation
			a.Members = immutable.NewSlice([]Member{bootstrap, other})
		}, true},
		{"Error: duplicate trust-root path", func(a *NewArgs) { a.TrustRoots = immutable.NewSlice([]string{"key", "key"}) }, true},
	}
	for _, test := range tests {
		a := NewArgs{Store: &blob.Azure{}, Catalog: &catalog.Store{}, Local: local, Members: immutable.NewSlice([]Member{bootstrap}),
			TemporaryRoot: "not-opened", TemporaryTotalBytes: math.MaxInt64, TemporaryHeadroomBytes: 1, RaftBytes: math.MaxInt64 - 1}
		if test.edit != nil {
			test.edit(&a)
		}
		if err := a.validate(); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
		if test.wantErr {
			if m, err := New(t.Context(), a); m != nil || err == nil {
				t.Fatalf("%s: returned manager %v, error %v", test.name, m, err)
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if m, err := New(ctx, NewArgs{}); m != nil || err != ctx.Err() {
		t.Fatal("canceled construction must not reach configuration or NodeHost setup", m, err)
	}
}
