//go:build iceflow_local_demo

package catalog

import (
	"bytes"
	"crypto/sha256"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// TestWriterHistoryGenesisTrial checks the difference between format rejection and access control. A v1 loader
// refuses the acknowledged genesis with its policy digest in both fresh volatile namespaces. The pool's
// read-only client cannot replace it; a pool built from a writable factory can. The replacement uses Blob Put
// directly, not a catalog API. This is not a trusted deployment, migration or recovery path.
func TestWriterHistoryGenesisTrial(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scope := localScope()
	const capacity = 900
	policy := &dispatch.ScopePolicy{FormatVersion: 2, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix,
		ProvisionId: "30000000-0000-4000-8000-000000000001", RootBytes: 65536, RegistryVersionBytes: 18, StatusVersionBytes: 18,
		InsertionBytes: 8192, NewStatusBytes: 8192, LaterStatusBytes: 8192, LaterRegistryBytes: 8192}
	decl, err := policy.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	pin := sha256.Sum256(decl)
	root := &dispatch.ScopeCells{FormatVersion: 2, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix,
		Capacity: capacity, PendingBytes: proto.Int64(600), PendingOperations: proto.Uint32(4), PolicySha256: pin[:]}
	initial, err := root.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	old := proto.CloneOf(root)
	old.FormatVersion, old.PolicySha256 = 1, nil
	replacement, err := old.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		wantErr bool
	}{
		{"Error: read-only client cannot replace the rejected root", true},
		{"Success: writable control replaces the rejected root", false},
	}
	for _, test := range tests {
		local, err := blob.NewLocal(ctx, scope.Container, scope.Prefix)
		if err != nil {
			t.Fatal(err)
		}
		factory := local.Reader
		if !test.wantErr {
			factory = local.Client
		}
		p, err := canonicalPool(ctx, factory, scope, capacity)
		if err != nil {
			t.Fatal(err)
		}
		create, err := local.Client().Put(ctx, blob.PutArgs{Location: p.root, IfNoneMatch: true, Size: int64(len(initial)),
			SHA256: sha256.Sum256(initial), Body: &bodyReader{data: initial}})
		if err := writeOutcome(ctx, create, "", err); err != nil {
			t.Fatalf("%s: creating genesis: %v", test.name, err)
		}
		before, tag, err := readSlotBlob(ctx, p.cells, p.root)
		if err != nil || tag != create.ETag || !bytes.Equal(before, initial) {
			t.Fatalf("%s: wrong initial root: %v", test.name, err)
		}
		if r, v, room, err := p.loadRoom(ctx); r != nil || v != "" || room != (poolRoom{}) || kindOf(err) != errors.TypeCorruptMetadata {
			t.Fatalf("%s: v1 loader failed to refuse genesis: root %t, tag %q, room %+v: %v", test.name, r != nil, v, room, err)
		}
		res, err := p.cells.Put(ctx, blob.PutArgs{Location: p.root, IfMatch: tag, Size: int64(len(replacement)),
			SHA256: sha256.Sum256(replacement), Body: &bodyReader{data: replacement}})
		want, wantTag := initial, tag
		if !test.wantErr {
			if err := writeOutcome(ctx, res, tag, err); err != nil {
				t.Fatalf("%s: replacing genesis: %v", test.name, err)
			}
			want, wantTag = replacement, res.ETag
			r, version, room, err := p.loadRoom(ctx)
			if err != nil || version != wantTag || !proto.Equal(r, old) || room != (poolRoom{capacity, 4, 600}) {
				t.Fatalf("%s: v1 loader did not accept replacement: tag %q, room %+v: %v", test.name, version, room, err)
			}
		} else if err == nil || kindOf(err) != errors.TypeUnsupportedOperation || res.Timing.Dispatched || res.ETag != "" {
			t.Fatalf("%s: expected an undispatched access refusal: %+v, %v", test.name, res, err)
		}
		after, version, err := readSlotBlob(ctx, p.cells, p.root)
		if err != nil || version != wantTag || !bytes.Equal(after, want) {
			t.Fatalf("%s: unexpected final version %q: %v", test.name, version, err)
		}
	}
}
