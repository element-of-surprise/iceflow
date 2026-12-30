package catalog_test

import (
	"math"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TestMixedRegistryRevisions exercises both orders of cursor insertion and sweep sealing. Neither operation
// may strand the other's cleanup, and a renewal must not consume the final two cleanup increments.
func TestMixedRegistryRevisions(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name        string
		cursorFirst bool
		room        uint64
		wantErr     bool
	}{
		{"Success: cursor then sweep can both finish", true, 4, false},
		{"Error: sweep would consume cursor release room", true, 3, true},
		{"Success: sweep then cursor can both finish", false, 4, false},
		{"Error: cursor would consume sweep completion room", false, 3, true},
	} {
		ctx := t.Context()
		e, p, refs := ggOrphans(t, 1)
		reg := e.genesis.encode(t, crRegistry, &storage.LifetimesRecord{FormatVersion: 1, Revision: math.MaxUint64 - test.room}, true)
		e.fb.seed(reg.Rel, reg.Raw)
		var handle model.Registration
		var fence catalog.DeletionFence
		pin := func() error {
			got, err := p.s.Pin(ctx, ptCursor(e))
			handle = got.Registration
			return err
		}
		seal := func() error {
			var err error
			fence, err = p.s.FenceDeletion(ctx, immutable.NewSlice(refs))
			return err
		}
		first, second := seal, pin
		if test.cursorFirst {
			first, second = pin, seal
		}
		if err := first(); err != nil {
			t.Fatal(test.name, err)
		}
		before := ptRevision(t, e)
		err := second()
		if msg := rcCheckErr(err, test.wantErr, errors.TypeUnsupportedOperation, rcPermanent); msg != "" {
			t.Fatal(test.name, msg)
		}
		if test.wantErr && ptRevision(t, e) != before {
			t.Fatal(test.name, "refused operation changed registry revision")
		}
		if !test.wantErr {
			if _, err := p.s.Renew(ctx, handle); rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent) != "" {
				t.Fatal(test.name, "renewal must leave both cleanup increments", err)
			}
		}
		if !handle.ID.IsZero() {
			if err := p.s.Release(ctx, catalog.ReleaseArgs{Registration: handle}); err != nil {
				t.Fatal(test.name, err)
			}
		}
		if fence.ID != "" {
			if err := p.s.CompleteDeletion(ctx, fence); err != nil {
				t.Fatal(test.name, err)
			}
		}
		if r := ggRegistry(t, e); len(r.Registrations) != 0 || !test.wantErr && r.Revision != math.MaxUint64 ||
			e.exists(refs[0]) != (fence.ID == "") {
			t.Error(test.name, "cleanups did not leave the expected registry and candidate")
		}
	}
}

// TestColdCursorReleaseRevision preserves release room for an earlier incarnation's live registration.
// The fresh attachment cannot use those reserved revisions or release the earlier registration itself.
func TestColdCursorReleaseRevision(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	reg := e.genesis.encode(t, crRegistry, &storage.LifetimesRecord{FormatVersion: 1, Revision: math.MaxUint64 - 3}, true)
	e.fb.seed(reg.Rel, reg.Raw)
	s, recoverPool, balance, restart := restartableProvider(t, e, 16)
	call := ptCursor(e)
	first, err := s.Pin(ctx, call)
	if err != nil {
		t.Fatal(err)
	}
	if err := recoverPool(); err != nil {
		t.Fatal(err)
	}
	s, err = restart()
	if err != nil {
		t.Fatal(err)
	}
	base := balance()
	before, _ := e.fb.object(crRegistry)
	puts := len(e.fb.journal(fakeSent, e.fb.on(fakePut, crRegistry)))
	pin, err := s.Pin(ctx, call)
	// This is an exhausted revision budget, not an expired incumbent to replace or a transient lease refusal.
	if msg := rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent); msg != "" || !pin.Registration.ID.IsZero() {
		t.Fatalf("new incarnation got registration %v: %s", pin.Registration, msg)
	}
	after, _ := e.fb.object(crRegistry)
	got := ggRegistry(t, e)
	if after.ETag != before.ETag || balance() != base || len(e.fb.journal(fakeSent, e.fb.on(fakePut, crRegistry))) != puts ||
		len(got.Registrations) != 1 || got.Registrations[0].Id != first.Registration.ID.String() {
		t.Fatal("refusal changed the old registration, funding or registry")
	}
}

// TestCursorReleaseRevisions drives the limited dispatcher with two overlapping cursors near the registry
// revision ceiling. An insertion or renewal must leave one revision per remaining release, not just one in total.
func TestCursorReleaseRevisions(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		room    uint64
		renew   bool
		wantErr bool
	}{
		{"Success: second insertion leaves two releases", 4, false, false},
		{"Error: second insertion would leave only one release", 3, false, true},
		{"Success: renewal leaves two releases", 5, true, false},
		{"Error: renewal would leave only one release", 4, true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		reg := e.genesis.encode(t, crRegistry, &storage.LifetimesRecord{FormatVersion: 1, Revision: math.MaxUint64 - test.room}, true)
		e.fb.seed(reg.Rel, reg.Raw)
		s, recoverPool, balance := cursorProvider(t, e, 24)
		call := ptCursor(e)
		var pins []model.Registration
		first, err := s.Pin(ctx, call)
		if err != nil {
			t.Fatal(err)
		}
		pins = append(pins, first.Registration)
		if err := recoverPool(); err != nil {
			t.Fatal(err)
		}
		before := ptRevision(t, e)
		base := balance()
		puts := func() int { return len(e.fb.journal(fakeSent, e.fb.on(fakePut, crRegistry))) }
		sent := puts()
		second, err := s.Pin(ctx, call)
		if err == nil {
			pins = append(pins, second.Registration)
		}
		if test.renew {
			if err != nil {
				t.Fatal(err)
			}
			if err := recoverPool(); err != nil {
				t.Fatal(err)
			}
			before = ptRevision(t, e)
			base, sent = balance(), puts()
			_, err = s.Renew(ctx, second.Registration)
		}
		if msg := rcCheckErr(err, test.wantErr, errors.TypeUnsupportedOperation, rcPermanent); msg != "" {
			t.Errorf("%s: %s", test.name, msg)
		}
		if test.wantErr && (ptRevision(t, e) != before || puts() != sent || balance() != base) {
			t.Errorf("%s: refused request changed funding or sent a registry replacement", test.name)
		}
		for _, pin := range pins {
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin}); err != nil {
				t.Errorf("%s: release %s: %v", test.name, pin.ID, err)
			}
		}
		if err := recoverPool(); err != nil || len(ggRegistry(t, e).Registrations) != 0 {
			t.Errorf("%s: releases left outstanding work: %v", test.name, err)
		}
		if !test.wantErr && ptRevision(t, e) != math.MaxUint64 {
			t.Errorf("%s: final release did not use the last reserved revision", test.name)
		}
	}
}
