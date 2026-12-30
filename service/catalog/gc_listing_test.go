package catalog_test

import (
	"fmt"
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// ggListing scripts one candidate listing from list, the store's own listing of the candidate, and the pass's visit.
type ggListing func(list func(visit func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error

// ggListScript runs script in place of the listing under location; every other request reaches the store unchanged.
type ggListScript struct {
	blob.Store
	location string
	script   ggListing
}

// List runs the script for location and the store's own listing for any other prefix.
func (s ggListScript) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if prefix != s.location {
		return s.Store.List(ctx, prefix, visit)
	}
	return s.script(func(v func(blob.ObjectInfo) error) error { return s.Store.List(ctx, prefix, v) }, visit)
}

// ggCanonicalList lists location through view, the canonical pool's view over its ggListScript, whose checked listing
// reports a stop that the script lost, altered or repeated. Every other request reaches the scripted store directly.
type ggCanonicalList struct {
	ggListScript
	view blob.Store
}

// List runs the canonical view's listing for location and the scripted store's listing for any other prefix.
func (s ggCanonicalList) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if prefix != s.location {
		return s.ggListScript.List(ctx, prefix, visit)
	}
	return s.view.List(ctx, prefix, visit)
}

// ggExtended stores an object whose name extends the env's orphan's. With exact it nominates the orphan, whose name
// lists first; otherwise it removes the orphan and nominates the orphan's name with the longer object's digest and
// size, so that only the name differs from the first listed entry.
func ggExtended(exact bool) func(e *ggEnv) model.ObjectRef {
	return func(e *ggEnv) model.ObjectRef {
		e.t.Helper()
		rel := e.rel(e.orphan.Location)
		longer := e.store(rel + "x")
		if exact {
			return e.orphan
		}
		e.fb.remove(rel)
		return model.ObjectRef{Location: e.orphan.Location, Digest: longer.Digest, Size: longer.Size}
	}
}

// TestGCCandidateListing checks that a candidate's listing confirms only the candidate's exact name, and only when List
// returns the pass's visitor stop exactly once and unchanged, even when the backend delivered the correct reference,
// version and age. Each row runs with the candidate's listing reaching the pass's visitor directly and through the
// canonical pool's view, whose checked listing reports a lost or altered stop itself; both must give the row's outcome.
// A lost, altered or repeated stop is a permanent CorruptMetadata contract violation that keeps an independent failure
// visible to errors.Is, and a failure before any entry is returned unchanged. A failed listing, or a valid one whose
// caller's context is done, ends the call with no store call but the worker lease's acquisition and release; no failure
// seals a sweep, and every call sends exactly one release of the worker lease and leaves no lease held.
func TestGCCandidateListing(t *testing.T) {
	t.Parallel()
	fault := errors.New("listing cleanup failed")
	busy := errors.New("listing service busy")
	unavailable := errors.E(t.Context(), errors.CatStorage, errors.TypeTemporaryUnavailable, busy)
	ordinary := func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
		return list(visit)
	}
	alter := func(edit func(*blob.ObjectInfo)) ggListing {
		return func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
			return list(func(o blob.ObjectInfo) error {
				edit(&o)
				return visit(o)
			})
		}
	}
	tests := []struct {
		name string
		// candidate prepares the store and returns the nominated candidate; nil nominates the env's orphan.
		candidate func(e *ggEnv) model.ObjectRef
		listing   ggListing
		// cancel cancels the caller's context once the candidate's listing returns.
		cancel   bool
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
		// cause is an independent failure that must stay visible to errors.Is.
		cause error
		// listingFails reports that the call must make no store call but the candidate's listing and the worker lease's.
		listingFails bool
	}{
		{name: "Success: exact visitor stop", listing: ordinary},
		{name: "Error: weak version cannot seal a deletion", listing: alter(func(o *blob.ObjectInfo) { o.ETag = `W/"1"` }),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true},
		{name: "Error: negative listed length cannot seal a deletion", listing: alter(func(o *blob.ObjectInfo) { o.Ref.Size = -1 }),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true},
		{name: "Error: listing outside requested prefix is not an absent candidate", listing: alter(func(o *blob.ObjectInfo) { o.Ref.Location = "az://warehouse/sibling" }),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true},
		{name: "Error: noncanonical longer name is not an absent candidate", listing: alter(func(o *blob.ObjectInfo) { o.Ref.Location += "%78" }),
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true},
		{name: "Success: the exact name lists before a longer name that extends it", candidate: ggExtended(true), listing: ordinary},
		{
			name: "Error: only a longer name extends the absent candidate", candidate: ggExtended(false), listing: ordinary,
			wantErr: true, wantType: errors.TypePreconditionFailed,
		},
		{
			name: "Error: an independent temporary failure before any entry is returned unchanged",
			listing: func(func(func(blob.ObjectInfo) error) error, func(blob.ObjectInfo) error) error {
				return unavailable
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable, cause: busy, listingFails: true,
		},
		{
			name: "Error: visitor stop joined before an independent failure",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				return errors.Join(list(visit), fault)
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, cause: fault, listingFails: true,
		},
		{
			name: "Error: visitor stop joined before a temporary failure",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				return errors.Join(list(visit), unavailable)
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, cause: busy, listingFails: true,
		},
		{
			name: "Error: temporary failure joined before the visitor stop",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				err := list(visit)
				return errors.Join(unavailable, err)
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, cause: busy, listingFails: true,
		},
		{
			name: "Error: visitor stop unwrapped by listing",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				return errors.Unwrap(list(visit))
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true,
		},
		{
			name: "Error: single wrapped visitor stop",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				return fmt.Errorf("listing did not complete normally: %w", list(visit))
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true,
		},
		{
			name: "Error: visitor stop suppressed",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				_ = list(visit)
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true,
		},
		{
			name: "Error: visitor stop replaced by a temporary failure",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				_ = list(visit)
				return unavailable
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, cause: busy, listingFails: true,
		},
		{
			name: "Error: a second visit after the visitor stop",
			listing: func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
				return list(func(o blob.ObjectInfo) error {
					_ = visit(o)
					return visit(o)
				})
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, listingFails: true,
		},
		{
			name: "Error: caller canceled after the exact visitor stop", listing: ordinary, cancel: true,
			wantErr: true, wantType: errors.TypeCanceled, perm: rcRetryable, listingFails: true,
		},
	}
	for _, test := range tests {
		for _, canonical := range []bool{false, true} {
			name := fmt.Sprintf("%s, canonical view %t", test.name, canonical)
			e := newGGEnv(t, ggOptions{})
			candidate := e.orphan
			if test.candidate != nil {
				candidate = test.candidate(e)
			}
			ctx, cancel := context.WithCancel(t.Context())
			listing := test.listing
			if test.cancel {
				listing = func(list func(func(blob.ObjectInfo) error) error, visit func(blob.ObjectInfo) error) error {
					defer cancel()
					return test.listing(list, visit)
				}
			}
			e.control.policy.Transport = func(s *fakeStore) blob.Store {
				scripted := ggListScript{Store: s, location: candidate.Location, script: listing}
				if !canonical {
					return scripted
				}
				return ggCanonicalList{ggListScript: scripted, view: catalog.ProbeCanonicalView(scripted, e.scope)}
			}
			p := e.open()
			e.expire(p)
			before := len(e.fb.events())
			fence, err := p.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{candidate}))
			cancel()

			if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
				t.Errorf("TestGCCandidateListing(%s): %s", name, msg)
			}
			if test.cause != nil && !errors.Is(err, test.cause) {
				t.Errorf("TestGCCandidateListing(%s): lost the independent failure %q: %v", name, test.cause, err)
			}
			var want []model.ObjectRef
			if !test.wantErr {
				want = []model.ObjectRef{candidate}
			}
			if got := fence.Objects.Copy(); !slices.Equal(got, want) {
				t.Errorf("TestGCCandidateListing(%s): sealed %v, want %v", name, got, want)
			}
			// A store call journals one return even when its context stopped it before any request was sent.
			listed, gcLease := e.fb.name(e.rel(candidate.Location)), e.fb.name(ggGCLease)
			var others []fakeOp
			releases := 0
			for _, ev := range e.fb.events()[before:] {
				r := ev.Request
				if r.Client != p.client {
					continue
				}
				worker := r.Name == gcLease && (r.Op == fakeAcquire || r.Op == fakeRelease)
				switch {
				case ev.Kind == fakeSent && worker && r.Op == fakeRelease:
					releases++
				case ev.Kind == fakeReturned && !worker && (r.Op != fakeList || r.Name != listed):
					others = append(others, r.Op)
				}
			}
			if test.listingFails && len(others) != 0 {
				t.Errorf("TestGCCandidateListing(%s): a failed candidate listing was followed by store calls %v", name, others)
			}
			if releases != 1 {
				t.Errorf("TestGCCandidateListing(%s): sent %d releases of the worker lease, want 1", name, releases)
			}
			for _, rel := range []string{ggGCLease, "catalog/current.pb"} {
				if o, ok := e.fb.object(rel); ok && o.Leased {
					t.Errorf("TestGCCandidateListing(%s): %s is still leased", name, rel)
				}
			}
		}
	}
}
