//go:build iceflow_local_demo

package catalog

import (
	"bytes"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// localFundStore exposes only a counting, create-only Put. Its fixture chooses whether the local backend
// receives the request and which acknowledgement the caller gets; no method can reconcile a lost reply.
type localFundStore struct {
	blob.Store
	target blob.Store
	root   string
	calls  int
	apply  bool
	reply  func(blob.WriteResult) (blob.WriteResult, error)
}

// Put forwards at most the test's requested create and transforms its successful reply.
func (s *localFundStore) Put(ctx context.Context, a blob.PutArgs) (blob.WriteResult, error) {
	s.calls++
	if a.Location != s.root || !a.IfNoneMatch || a.IfMatch != "" || a.LeaseID != (blob.LeaseID{}) {
		return blob.WriteResult{}, errors.ErrInvalidArgument(ctx, errors.New("expected only a fresh local pool create"))
	}
	var result blob.WriteResult
	if s.apply {
		var err error
		result, err = s.target.Put(ctx, a)
		if err != nil {
			return result, err
		}
	}
	return s.reply(result)
}

// TestLocalFunding requires one acknowledged create, never adopts an existing root and compares the stored
// bytes and version across a refused second provisioning. Reply faults are fixture-only, not Local behavior.
func TestLocalFunding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	scope := localScope()
	tests := []struct {
		name    string
		apply   bool
		reply   func(blob.WriteResult) (blob.WriteResult, error)
		wantErr bool
	}{
		{"Success: acknowledged create", true, func(r blob.WriteResult) (blob.WriteResult, error) { return r, nil }, false},
		{"Error: no dispatch or acknowledgement", false, func(r blob.WriteResult) (blob.WriteResult, error) { return r, nil }, true},
		{"Error: applied without a returned version", true, func(r blob.WriteResult) (blob.WriteResult, error) { r.ETag = ""; return r, nil }, true},
		{"Error: applied with an undispatched acknowledgement", true, func(r blob.WriteResult) (blob.WriteResult, error) { r.Timing.Dispatched = false; return r, nil }, true},
		{"Error: applied with contradictory refusal", true, func(r blob.WriteResult) (blob.WriteResult, error) {
			return r, errors.E(ctx, errors.CatStorage, errors.TypePreconditionFailed, errors.New("fixture refusal"))
		}, true},
	}
	for _, test := range tests {
		local, err := blob.NewLocal(ctx, scope.Container, scope.Prefix)
		if err != nil {
			t.Fatal(err)
		}
		p, err := canonicalPool(ctx, local.Client, scope, 256)
		if err != nil {
			t.Fatal(err)
		}
		s := &localFundStore{target: local.Client(), root: p.root, apply: test.apply, reply: test.reply}
		provision := p
		provision.cells = s
		err = fundLocal(ctx, provision)
		if s.calls != 1 || (test.wantErr && kindOf(err) != errors.TypeIndeterminateCommit) || (!test.wantErr && err != nil) {
			t.Errorf("%s: %d attempts, result %v", test.name, s.calls, err)
		}
		before, tag, err := readSlotBlob(ctx, local.Reader(), p.root)
		if !test.apply {
			if kindOf(err) != errors.TypeNotFound || before != nil || tag != "" {
				t.Errorf("%s: absent record returned %d bytes, tag %q / %v", test.name, len(before), tag, err)
			}
			continue
		}
		if err != nil || !tag.Valid() {
			t.Fatalf("%s: initial root: %v", test.name, err)
		}
		loaded, version, free, err := p.load(ctx)
		if err != nil || version != tag || free != 256 || loaded.GetCapacity() != 256 || len(loaded.GetAllocations()) != 0 {
			t.Fatalf("%s: unexpected initial funding: %d / %v", test.name, free, err)
		}
		if err := fundLocal(ctx, p); kindOf(err) != errors.TypePreconditionFailed {
			t.Errorf("%s: duplicate create accepted: %v", test.name, err)
		}
		after, last, err := readSlotBlob(ctx, local.Reader(), p.root)
		if err != nil || last != tag || !bytes.Equal(before, after) {
			t.Errorf("%s: duplicate changed initial funding: %v", test.name, err)
		}
	}
}
