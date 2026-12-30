package catalog

import (
	"bytes"
	"crypto/sha256"
	"io"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// slotObservationTarget serves one scripted GET; all other operations use the refusing fixture.
type slotObservationTarget struct {
	*hpStore
	location string
	object   blob.Object
	err      error
	gets     int
}

// Get returns the scripted response for the expected request, even if its metadata names another location.
func (s *slotObservationTarget) Get(_ context.Context, loc string) (blob.Object, error) {
	s.gets++
	if loc != s.location || s.gets != 1 {
		return blob.Object{}, errors.New("unexpected observation read")
	}
	return s.object, s.err
}

// TestSlotObservation requires complete bounded target comparison and a live, clean close before a cell CAS.
// The provider counts even a rejected write, so cancellation cannot masquerade as a refused observation CAS.
func TestSlotObservation(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                string
		status, longer, end bool
		fault               bool
		change              func(*blob.Object)
		noRead              bool
		nilBody             bool
		wantErr             errors.Type
	}{
		{name: "Success: confirmed immutable identity"},
		{name: "Success: confirmed initial status", status: true},
		{name: "Error: successful GET with a typed-nil body", noRead: true, nilBody: true, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: longer identity differs after bounded comparison", longer: true, wantErr: errors.TypeCorruptMetadata},
		{name: "Error: longer status is not the initial version", longer: true, status: true, wantErr: errors.TypeTemporaryUnavailable},
		{name: "Error: close cancels matching identity", end: true, wantErr: errors.TypeCanceled},
		{name: "Error: close cancels matching status", end: true, status: true, wantErr: errors.TypeCanceled},
		{name: "Error: canceled close preserves late read and cleanup faults", status: true, longer: true, end: true, fault: true, wantErr: errors.TypeCanceled},
		{name: "Error: matching identity bytes from another location", noRead: true, wantErr: errors.TypeCorruptMetadata,
			change: func(o *blob.Object) { o.Ref.Location += "/other" }},
		{name: "Error: negative size", noRead: true, wantErr: errors.TypeCorruptMetadata,
			change: func(o *blob.Object) { o.Ref.Size = -1 }},
		{name: "Error: size beyond provider limit", noRead: true, wantErr: errors.TypeCorruptMetadata,
			change: func(o *blob.Object) { o.Ref.Size = slotLimit + 1 }},
		{name: "Error: matching status with weak version", status: true, wantErr: errors.TypeCorruptMetadata,
			change: func(o *blob.Object) { o.ETag = `W/"target"` }},
	}

	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		f := newHPFixture(t, ctx, hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION})
		state := f.slot
		state.StatusObserved = false
		data, loc := state.Create.Body, state.Destination
		if test.status {
			data, loc = state.Status.Body, newLayout(hpScope).location(statusName(f.tx))
		} else {
			state.Observed, state.Status = false, nil
		}
		if test.longer {
			data = append(bytes.Clone(data), make([]byte, 80*sizes.KiB)...)
		}
		cell := &heStore{hpStore: &hpStore{objects: map[string]hpObject{}}, root: "cell"}
		raw, err := proto.Marshal(state)
		if err != nil {
			t.Fatal(err)
		}
		cell.set(cell.root, raw)
		readFault, closeFault := errors.New("late read"), errors.New("failed close")
		r := &comparisonReader{Reader: bytes.NewReader(data), end: io.EOF, reused: true}
		if test.fault {
			r.end = readFault
		}
		closes := 0
		body := comparisonClose{r, func() error {
			closes++
			if test.end {
				cancel()
			}
			if test.fault {
				return closeFault
			}
			return nil
		}}
		target := &slotObservationTarget{hpStore: &hpStore{}, location: loc, object: blob.Object{ETag: `"target"`, Body: body,
			Ref: model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)}}}
		if test.change != nil {
			test.change(&target.object)
		}
		wantCloses := 1
		if test.nilBody {
			target.object.Body = (*comparisonClose)(nil)
			wantCloses = 0
		}
		slot := identitySlot{cells: cell, targets: target, cell: cell.root, scope: hpScope, tx: f.tx}
		absent, err := slot.observeEnrolled(ctx, true)
		cancel()
		// Recovery must stop on corruption rather than retry it as an unconfirmed mutable status.
		if diff := bcCheckErr(err, test.wantErr != 0, test.wantErr, test.wantErr == errors.TypeCorruptMetadata); diff != "" || absent ||
			target.gets != 1 || target.other != 0 || closes != wantCloses || r.ended == test.noRead || test.noRead && r.peak != 0 ||
			!r.reused || r.peak > 32*sizes.KiB ||
			test.fault && (!errors.Is(err, readFault) || !errors.Is(err, closeFault)) || test.end && !errors.Is(err, context.Canceled) {
			t.Fatalf("%s: absent %t, reads/closes %d/%d, peak %d: %s (%v)", test.name, absent, target.gets, closes, r.peak, diff, err)
		}
		if test.wantErr != 0 {
			if cell.rootPuts != 0 || !bytes.Equal(cell.objects[cell.root].data, raw) {
				t.Fatalf("%s: refused read attempted a cell update", test.name)
			}
			continue
		}
		state.Observed, state.StatusObserved = true, test.status
		got, _, err := slot.load(t.Context())
		if err != nil || cell.rootPuts != 1 || !proto.Equal(got, state) {
			t.Fatalf("%s: observation not recorded exactly once: %v", test.name, err)
		}
	}
}

// TestReconcileFirstTarget checks the root update after a terminal or ticket renewal observation. Refusals
// must leave every grant in the original root, even if a target has the desired bytes at a spent version.
// Longer responses still reach EOF with bounded scratch; a failed GET closes its body without reading it.
func TestReconcileFirstTarget(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                          string
		registry, longer, cancelClose bool
		failedGet                     bool
		tag                           blob.ETag
		wantErr                       errors.Type
	}{
		{name: "Success: terminal at fresh version", tag: `"h3"`},
		{name: "Success: ticket renewal at fresh version", registry: true, tag: `"h1"`},
		{name: "Error: terminal at original status condition", tag: `"h1"`, wantErr: errors.TypeTemporaryUnavailable},
		{name: "Error: renewal at original installation condition", registry: true, tag: `"h3"`, wantErr: errors.TypeTemporaryUnavailable},
		{name: "Error: larger status read through EOF", longer: true, tag: `"fresh"`, wantErr: errors.TypeTemporaryUnavailable},
		{name: "Error: canceled close on matching renewal", registry: true, cancelClose: true, tag: `"fresh"`, wantErr: errors.TypeCanceled},
		{name: "Error: failed GET with a body", failedGet: true, tag: `"fresh"`, wantErr: errors.TypeCorruptMetadata},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		f := newHPFixture(t, ctx, hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, renew: true})
		loc, data := newLayout(hpScope).location(statusName(f.tx)), f.status
		observed := &f.attempt.Terminal.Observed
		if test.registry {
			f.attempt.Terminal = nil
			observed = &f.attempt.Reservation.Renewals[0].Observed
			loc, data = newLayout(hpScope).location(lifetimesName), f.registry
		}
		*observed = false
		if test.longer {
			data = append(bytes.Clone(data), make([]byte, 80*sizes.KiB)...)
		}
		r := &comparisonReader{Reader: bytes.NewReader(data), end: io.EOF, reused: true}
		closes := 0
		target := &slotObservationTarget{hpStore: &hpStore{}, location: loc, object: blob.Object{ETag: test.tag,
			Ref: model.ObjectRef{Location: loc, Size: int64(len(data)), Digest: sha256.Sum256(data)},
			Body: comparisonClose{r, func() error {
				closes++
				if test.cancelClose {
					cancel()
				}
				return nil
			}}}}
		if test.failedGet {
			target.err = errors.New("GET failed after opening body")
		}
		cells := &heStore{hpStore: &hpStore{objects: map[string]hpObject{}}, root: "pool"}
		p := scopeCells{scope: hpScope, cells: cells, targets: target, root: cells.root, capacity: hpCapacity}
		f.install(t, cells.hpStore, p)
		before := cells.objects[p.root]
		err := p.reconcileFirst(ctx, f.tx)
		cancel()
		if diff := bcCheckErr(err, test.wantErr != 0, test.wantErr, test.wantErr == errors.TypeCorruptMetadata); diff != "" ||
			target.gets != 1 || target.other != 0 || r.ended == test.failedGet || !r.reused || r.peak > 32*sizes.KiB || closes != 1 ||
			test.failedGet && (r.peak != 0 || !errors.Is(err, target.err)) {
			t.Fatalf("%s: reads/closes %d/%d, peak %d: %s (%v)", test.name, target.gets, closes, r.peak, diff, err)
		}
		if test.wantErr != 0 {
			after := cells.objects[p.root]
			if cells.rootPuts != 0 || after.tag != before.tag || !bytes.Equal(after.data, before.data) {
				t.Fatalf("%s: refused target changed the root", test.name)
			}
			continue
		}
		*observed = true
		got, _, _, err := p.load(t.Context())
		if err != nil || cells.rootPuts != 1 || !proto.Equal(got, f.root) {
			t.Fatalf("%s: did not record exactly the selected observation: %v", test.name, err)
		}
	}
}

// TestSlotReadClose checks cancellation before a collecting read and during its close. Neither returns
// bytes or an ETag, and both close the body, even when cancellation preceded the first read.
func TestSlotReadClose(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		before, end bool
	}{
		{"Success: live close returns bytes and version", false, false},
		{"Error: cancellation during close discards both", false, true},
		{"Error: canceled before the first read", true, false},
	}
	for _, test := range tests {
		ctx, cancel := context.WithCancel(t.Context())
		data := []byte("provider root")
		r := &comparisonReader{Reader: bytes.NewReader(data), end: io.EOF}
		closes := 0
		obj := blob.Object{ETag: `"root"`, Ref: model.ObjectRef{Location: "root", Size: int64(len(data)), Digest: sha256.Sum256(data)},
			Body: comparisonClose{r, func() error {
				closes++
				if test.end {
					cancel()
				}
				return nil
			}}}
		if test.before {
			cancel()
		}
		b, tag, err := readSlotObject(ctx, obj, "root")
		cancel()
		stopped := test.before || test.end
		if closes != 1 || (test.before && (r.ended || r.Len() != len(data))) ||
			stopped && (b != nil || tag != "" || !errors.Is(err, context.Canceled) || kindOf(err) != errors.TypeCanceled) ||
			!stopped && (err != nil || tag != obj.ETag || !bytes.Equal(b, data)) {
			t.Errorf("%s: got %q at %q, closes %d: %v", test.name, b, tag, closes, err)
		}
	}
}
