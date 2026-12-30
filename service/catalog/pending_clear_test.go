package catalog

import (
	"bytes"
	"maps"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// pcRead is one entry of a fixture's read journal: a location the classifier read and the version served to it.
type pcRead struct {
	location string
	tag      blob.ETag
}

// pcRegistry selects the target registry's version before a row's own preparation.
type pcRegistry int

const (
	// pcPending pins the fixture's registry bytes at the enrolled clear's If-Match, the version that an unconfirmed
	// clear's send would replace.
	pcPending pcRegistry = iota
	// pcFresh leaves the fixture's registry bytes at the fresh version under which install stored them.
	pcFresh
)

// pcFault is the error with which a pcStore fails a read. A refusal after that read must be exactly this error.
var pcFault = errors.New("injected read failure")

// pcStore is an hpStore that, while journal is set, records every read in it, a failed read included, and fails its
// fault'th read since journal was set with pcFault, before the hpStore serves it or runs its hook.
type pcStore struct {
	*hpStore
	journal *[]pcRead
	fault   int
	gets    int
}

// Get records location with the version served there, or with no version when the read fails, and fails exactly the
// fault'th journaled read; every other read is the hpStore's.
func (s *pcStore) Get(ctx context.Context, location string) (blob.Object, error) {
	if s.journal == nil {
		return s.hpStore.Get(ctx, location)
	}
	s.gets++
	if s.gets == s.fault {
		s.reads++
		*s.journal = append(*s.journal, pcRead{location: location})
		return blob.Object{}, pcFault
	}
	*s.journal = append(*s.journal, pcRead{location: location, tag: s.objects[location].tag})
	return s.hpStore.Get(ctx, location)
}

// pcReorder returns data, an encoded LifetimesRecord, with its top-level fields in reverse wire order: other bytes that
// the catalog's own decoder accepts as an equal record, which a writer emitting fields in another order could store.
func pcReorder(t *testing.T, ctx context.Context, data []byte) []byte {
	t.Helper()
	var fields [][]byte
	for b := data; len(b) > 0; {
		_, _, n := protowire.ConsumeField(b)
		if n < 0 {
			t.Fatal(protowire.ParseError(n))
		}
		fields, b = append(fields, b[:n]), b[n:]
	}
	slices.Reverse(fields)
	out := bytes.Join(fields, nil)
	var want, got storage.LifetimesRecord
	if err := decodeRecord(ctx, data, &want); err != nil {
		t.Fatal(err)
	}
	if err := decodeRecord(ctx, out, &got); err != nil {
		t.Fatal(err)
	}
	if bytes.Equal(out, data) || !proto.Equal(&got, &want) {
		t.Fatal("fixture: reordering does not give other bytes of an equal record")
	}
	return out
}

// TestObservePendingClear checks that observePendingClear classifies, without writing, the target registry of an
// installed first DrainMember attempt whose holder recorded ADMISSION_FAILED and whose first clear is enrolled but not
// observed, as either the clear's exact predecessor at exactly its If-Match or its exact result at another version,
// and refuses every other shape and every other registry observation. Its controls keep the unconfirmed
// classification from standing for the send's absence and the applied classification from standing for a recorded
// confirmation; keep observePredecessor refusing every enrolled clear while this classifier accepts it; and require
// inconsistent clear histories to fail at the common pool load. Its precedence rows
// require a registry that does not classify to wait for the root bracket, so that a replaced root or the second root
// read's own failure displaces that conflict, while every failed read and every earlier refusal returns at once and
// unchanged. Each row records a read journal, failed reads included, and requires that the store saw no write,
// listing or lease request. Rows marked synthetic hold versions that a store with strong ETags cannot serve with those
// bytes; they isolate one check as defense in depth and claim nothing about reachability.
func TestObservePendingClear(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, key: "drain-1", revision: 3}
	renewed, adding, registered := drain, drain, drain
	renewed.renew, adding.kind, registered.reader = true, model.KindAddMember, true
	// Another publication DrainMember, whose clear writes exactly drain's predecessor.
	clearing := drain
	clearing.key, clearing.revision = "drain-0", drain.revision-2
	l := newLayout(hpScope)
	registryLoc := l.location(lifetimesName)

	// pin stores data at location under exactly tag, standing in for a version the store issued earlier.
	pin := func(s *hpStore, location string, data []byte, tag string) {
		s.objects[location] = hpObject{data: bytes.Clone(data), tag: blob.ETag(tag)}
	}
	// otherClear adds another transaction's terminal reservation whose clear, observed or not, wrote f's predecessor
	// before f's installation.
	otherClear := func(t *testing.T, f *hpFixture, observed bool) {
		t.Helper()
		b := newHPFixture(t, ctx, clearing)
		if !bytes.Equal(b.cleared, f.prior) {
			t.Fatal("fixture: the other clear does not write this reservation's predecessor")
		}
		b.attempt.Reservation.IfMatch = `"b3"`
		b.attempt.Reservation.Clear = b.clear(observed)
		b.attempt.Reservation.Clear.IfMatch = `"b4"`
		f.add(b)
	}
	// renewAgain appends a second observed renewal, conditioned on "h6", to a renewed fixture and enrolls a fresh
	// unobserved clear of its new latest ticket.
	renewAgain := func(t *testing.T, f *hpFixture) {
		t.Helper()
		f.secondRenewal(t)
		f.attempt.Reservation.Clear = f.clear(false)
	}

	tests := []struct {
		name   string
		config hpConfig
		// edit changes the fixture after the loop has enrolled its unobserved clear, f.clear(false), and before
		// install.
		edit     func(t *testing.T, f *hpFixture)
		registry pcRegistry
		// prepare changes the store after install and registry.
		prepare func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture)
		unbound bool
		absent  bool
		want    clearState
		// repeat, when set on a success row, is the classification that a second observation must return.
		repeat clearState
		// legacy requires observePredecessor to accept the same store; otherwise, after a success, it must refuse.
		legacy    bool
		wantErr   bool
		kind      errors.Type
		permanent bool
		// fault, when nonzero, fails that read, counted from 1, with pcFault, which the refusal must then be.
		fault int
		// reads is the number of reads, a failed one included, that a refusal follows; a success always makes 5.
		reads int
	}{
		{name: "Success: latest ticket at the clear's If-Match is unconfirmed", config: drain, want: clearUnconfirmed},
		{name: "Success: renewed ticket at the clear's If-Match is unconfirmed", config: renewed, want: clearUnconfirmed},
		{
			name: "Success: cleared bytes at a fresh version are applied", config: drain, registry: pcFresh,
			edit: func(t *testing.T, f *hpFixture) { f.registry = f.cleared },
			want: clearApplied,
		},
		{
			name: "Success: renewed ticket's cleared bytes at a fresh version are applied", config: renewed, registry: pcFresh,
			edit: func(t *testing.T, f *hpFixture) { f.registry = f.cleared },
			want: clearApplied,
		},
		{
			// Control for the unobserved other clear below: only the observation differs.
			name: "Success: another reservation's observed clear", config: drain,
			edit: func(t *testing.T, f *hpFixture) { otherClear(t, f, true) },
			want: clearUnconfirmed,
		},
		{
			// The clear's send is not a pool enrollment, so it can land between the registry read and the second root
			// read without changing the root. The unconfirmed result is then stale on return.
			name: "Success: a clear landing after the registry read leaves the unconfirmed result stale", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.onGet = func(s *hpStore, location string) {
					if location == registryLoc {
						s.set(registryLoc, f.cleared)
					}
				}
			},
			want: clearUnconfirmed, repeat: clearApplied,
		},

		// The enrolled clear.
		{
			// The no-clear case is observePredecessor's, and the holder may still enroll a clear.
			name: "Error: no clear enrolled", config: drain, registry: pcFresh, legacy: true,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Reservation.Clear = nil },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 1,
		},
		{
			name: "Error: clear already observed", config: drain, registry: pcFresh,
			edit: func(t *testing.T, f *hpFixture) {
				f.attempt.Reservation.Clear.Observed = true
				f.registry = f.cleared
			},
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true, reads: 1,
		},
		{
			name: "Error: clear conditioned on the version the installation replaced", config: renewed,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Reservation.Clear.IfMatch = f.attempt.Reservation.IfMatch },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			name: "Error: clear conditioned on the version an earlier renewal replaced", config: renewed,
			edit: func(t *testing.T, f *hpFixture) {
				renewAgain(t, f)
				f.attempt.Reservation.Clear.IfMatch = f.attempt.Reservation.Renewals[0].IfMatch
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			// Control for the row above: two renewals alone are classified.
			name: "Success: twice renewed ticket at the clear's If-Match is unconfirmed", config: renewed,
			edit: renewAgain, want: clearUnconfirmed,
		},
		{
			name: "Error: clear repeats a renewal's operation ID", config: renewed,
			edit: func(t *testing.T, f *hpFixture) {
				f.attempt.Reservation.Clear.OperationId = f.attempt.Reservation.Renewals[0].OperationId
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			name: "Error: clear repeats the earlier of two renewals' operation ID", config: renewed,
			edit: func(t *testing.T, f *hpFixture) {
				renewAgain(t, f)
				f.attempt.Reservation.Clear.OperationId = f.attempt.Reservation.Renewals[0].OperationId
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			name: "Error: clear repeats the later of two renewals' operation ID", config: renewed,
			edit: func(t *testing.T, f *hpFixture) {
				renewAgain(t, f)
				f.attempt.Reservation.Clear.OperationId = f.attempt.Reservation.Renewals[1].OperationId
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			name: "Error: clear repeats the installation's operation ID", config: drain,
			edit: func(t *testing.T, f *hpFixture) {
				f.attempt.Reservation.Clear.OperationId = f.attempt.Reservation.OperationId
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			name: "Error: clear digest is not the cleared registry's", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Reservation.Clear.Sha256 = hpSum(f.latest) },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 2,
		},
		{
			name: "Error: clear size is not below the installed registry's", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.attempt.Reservation.Clear.Size = int64(len(f.latest)) },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},

		// The target registry. An observation that does not classify waits for the root bracket, so each of these
		// refusals follows all five reads.
		{
			// Identical bytes at a newer version may follow a landed clear and an identical reinstallation, or an
			// identical rewrite; neither is the clear's predecessor.
			name: "Error: latest ticket at a newer version", config: drain, registry: pcFresh,
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: latest ticket at the version its write replaced (synthetic)", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, registryLoc, f.latest, f.attempt.Reservation.IfMatch)
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: renewed ticket's installation at the clear's If-Match (synthetic)", config: renewed,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = f.attempt.Reservation.Body },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: cleared bytes at the clear's If-Match (synthetic)", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = f.cleared },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: cleared bytes at the version the installation replaced (synthetic)", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, registryLoc, f.cleared, f.attempt.Reservation.IfMatch)
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: cleared bytes at the version a renewal replaced (synthetic)", config: renewed,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, registryLoc, f.cleared, f.attempt.Reservation.Renewals[0].IfMatch)
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: cleared bytes at the version the earlier of two renewals replaced (synthetic)", config: renewed,
			edit: renewAgain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, registryLoc, f.cleared, f.attempt.Reservation.Renewals[0].IfMatch)
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: cleared bytes at the version the later of two renewals replaced (synthetic)", config: renewed,
			edit: renewAgain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, registryLoc, f.cleared, f.attempt.Reservation.Renewals[1].IfMatch)
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: the reservation's predecessor at a fresh version", config: drain, registry: pcFresh,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = f.prior },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			// Classification compares exact bytes: an equal record that another writer encoded in another field order
			// is not the deterministic result.
			name: "Error: cleared bytes in another wire order at a fresh version", config: drain, registry: pcFresh,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = pcReorder(t, ctx, f.cleared) },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			name: "Error: latest ticket in another wire order at the clear's If-Match (synthetic)", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.registry = pcReorder(t, ctx, f.latest) },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 5,
		},
		{
			// The reader refuses the version before classification, so the bracket does not follow.
			name: "Error: registry at a weak version", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, registryLoc, f.registry, "W/"+f.attempt.Reservation.Clear.IfMatch)
			},
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 4,
		},

		// Precedence. A failed read or a refusal before the registry classification returns at once, so a provider
		// root replaced meanwhile never displaces it. A registry that does not classify finishes the bracket first, so
		// a replaced root, or the second root read's own failure, displaces its conflict.
		{
			name: "Error: provider root replaced during a registry read that does not classify", config: drain, registry: pcFresh,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.onGet = func(s *hpStore, location string) {
					if location == registryLoc {
						s.set(p.root, s.objects[p.root].data)
					}
				}
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, reads: 5,
		},
		{
			name: "Error: second root read fails after a registry read that does not classify", config: drain, registry: pcFresh,
			wantErr: true, fault: 5, reads: 5,
		},
		{
			name: "Error: second root read fails after a classified registry read", config: drain,
			wantErr: true, fault: 5, reads: 5,
		},
		{
			name: "Error: registry read fails after the provider root was replaced", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.onGet = func(s *hpStore, location string) {
					if location == l.location(statusName(f.tx)) {
						s.set(p.root, s.objects[p.root].data)
					}
				}
			},
			wantErr: true, fault: 4, reads: 4,
		},
		{
			name: "Error: target status read fails", config: drain,
			wantErr: true, fault: 3, reads: 3,
		},
		{
			name: "Error: target status mismatch after the provider root was replaced during its read", config: drain,
			edit: func(t *testing.T, f *hpFixture) { f.status = f.admitting },
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.onGet = func(s *hpStore, location string) {
					if location == l.location(statusName(f.tx)) {
						s.set(p.root, s.objects[p.root].data)
					}
				}
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 3,
		},

		// The target status, the pool and the bounded shape.
		{
			name: "Error: target status is not the terminal status", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { f.status = f.admitting },
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 3,
		},
		{
			name: "Error: target status at the version the terminal status replaced (synthetic)", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				pin(s, l.location(statusName(f.tx)), f.status, f.attempt.Terminal.IfMatch)
			},
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 3,
		},
		{
			name: "Error: another reservation's unobserved clear", config: drain,
			edit:    func(t *testing.T, f *hpFixture) { otherClear(t, f, false) },
			wantErr: true, kind: errors.TypeTemporaryUnavailable, reads: 1,
		},
		{
			// Identical root bytes at a fresh ETag still refuse: the bracket compares versions, not bytes.
			name: "Error: provider root replaced during the target reads", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) {
				s.onGet = func(s *hpStore, location string) {
					if location == registryLoc {
						s.set(p.root, s.objects[p.root].data)
					}
				}
			},
			wantErr: true, kind: errors.TypeTemporaryUnavailable, reads: 5,
		},
		{
			name: "Error: another publication kind", config: adding,
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true, reads: 2,
		},
		{
			name: "Error: registry with a registration", config: registered,
			wantErr: true, kind: errors.TypeUnsupportedOperation, permanent: true, reads: 2,
		},
		{
			name: "Error: transaction without an allocation", config: drain, absent: true,
			wantErr: true, kind: errors.TypePreconditionFailed, reads: 1,
		},
		{
			name: "Error: malformed provider root", config: drain,
			prepare: func(t *testing.T, s *hpStore, p scopeCells, f *hpFixture) { s.set(p.root, []byte{0xff}) },
			wantErr: true, kind: errors.TypeCorruptMetadata, permanent: true, reads: 1,
		},
		{
			name: "Error: pool without canonical binding", config: drain, unbound: true,
			wantErr: true, kind: errors.TypeInvalidArgument, permanent: true,
		},
	}
	for _, test := range tests {
		f := newHPFixture(t, ctx, test.config)
		f.attempt.Reservation.Clear = f.clear(false)
		if test.edit != nil {
			test.edit(t, f)
		}
		s := &hpStore{objects: map[string]hpObject{}}
		w := &pcStore{hpStore: s}
		p, err := canonicalPool(ctx, func() blob.Store { return w }, hpScope, hpCapacity)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		f.install(t, s, p)
		if test.registry == pcPending && f.attempt.Reservation.Clear != nil {
			pin(s, registryLoc, f.registry, f.attempt.Reservation.Clear.IfMatch)
		}
		if test.prepare != nil {
			test.prepare(t, s, p, f)
		}
		p.bound = !test.unbound
		tx := f.tx
		if test.absent {
			tx = model.TransactionID(strings.Repeat("1", 64))
		}
		var journal []pcRead
		hook := s.onGet
		w.journal, w.fault = &journal, test.fault
		before := maps.Clone(s.objects)

		got, err := p.observePendingClear(ctx, tx)
		w.journal = nil
		if s.reads != len(journal) {
			t.Errorf("%s: the store served %d reads, %d journaled", test.name, s.reads, len(journal))
		}
		if s.other != 0 {
			t.Errorf("%s: made %d writes, listings or lease requests, want 0", test.name, s.other)
		}
		order := []string{p.root, p.slot(f.tx).cell, l.location(statusName(f.tx)), registryLoc, p.root}
		var read []string
		for _, r := range journal {
			read = append(read, r.location)
		}
		switch {
		case err == nil && test.wantErr:
			t.Errorf("%s: got err == nil, want err != nil", test.name)
			continue
		case err != nil && !test.wantErr:
			t.Errorf("%s: got err == %v, want err == nil", test.name, err)
			continue
		case err != nil:
			// The kind selects the caller's branch: TemporaryUnavailable retries a fresh observation,
			// PreconditionFailed abandons this classification, and the permanent kinds stop this handoff path. A
			// failed read's own error must reach the caller unchanged, never displaced by a later refusal.
			if test.fault != 0 {
				if err != pcFault {
					t.Errorf("%s: got %v, want the failed read's own error %v", test.name, err, pcFault)
				}
			} else if d := errors.Details(err); errors.Type(d.GetKind()) != test.kind || d.GetPermanent() != test.permanent {
				t.Errorf("%s: got %v (permanent %t), want %v (permanent %t)", test.name, err, d.GetPermanent(), test.kind, test.permanent)
			}
			if got != (pendingClear{}) {
				t.Errorf("%s: a refusal returned the observation %+v, want the zero value", test.name, got)
			}
			if !slices.Equal(read, order[:test.reads]) {
				t.Errorf("%s: refused after reading %v, want %v", test.name, read, order[:test.reads])
			}
			if test.legacy {
				if _, err := p.observePredecessor(ctx, f.tx); err != nil {
					t.Errorf("%s: observePredecessor got %v, want nil", test.name, err)
				}
			}
			continue
		}

		if !slices.Equal(read, order) {
			t.Errorf("%s: read %v, want %v", test.name, read, order)
			continue
		}
		if got.tx != f.tx || got.ticket != f.ticket {
			t.Errorf("%s: got transaction %s ticket %s, want %s and %s", test.name, got.tx, got.ticket, f.tx, f.ticket)
		}
		if got.root != journal[0].tag || got.root != journal[4].tag || got.status != journal[2].tag || got.registry != journal[3].tag {
			t.Errorf("%s: got versions %s %s %s, want the versions read %v", test.name, got.root, got.status, got.registry, journal)
		}
		if got.state != test.want {
			t.Errorf("%s: got state %d, want %d", test.name, got.state, test.want)
		}
		if clear := f.attempt.Reservation.Clear.IfMatch; (got.state == clearUnconfirmed) != (string(got.registry) == clear) {
			t.Errorf("%s: got state %d at registry version %s, clear If-Match %s", test.name, got.state, got.registry, clear)
		}
		if hook == nil && !maps.EqualFunc(before, s.objects, func(a, b hpObject) bool { return a.tag == b.tag && bytes.Equal(a.data, b.data) }) {
			t.Errorf("%s: the observation changed the store", test.name)
		}
		// The classification records nothing: the enrolled clear stays unobserved, and observePredecessor still
		// refuses it.
		if _, err := p.observePredecessor(ctx, f.tx); errors.Type(errors.Details(err).GetKind()) != errors.TypeUnsupportedOperation ||
			!errors.Details(err).GetPermanent() {
			t.Errorf("%s: observePredecessor got %v, want a permanent UnsupportedOperation", test.name, err)
		}
		if test.repeat != clearUnknown {
			if again, err := p.observePendingClear(ctx, f.tx); err != nil || again.state != test.repeat {
				t.Errorf("%s: a repeat observation got state %d, err %v, want state %d", test.name, again.state, err, test.repeat)
			} else if again.root != got.root || again.registry == got.registry {
				t.Errorf("%s: the repeat observation got root %s registry %s, want root %s at a later registry version", test.name, again.root, again.registry, got.root)
			}
		}
	}
}

// TestHandoffPredecessorMismatchOrder checks that observePredecessor keeps its own order, refusing a registry that is
// not the latest observed ticket before its second root read, although observePendingClear, which shares its other
// stages, finishes its bracket first. Its schedule replaces the provider root during the registry read; the matching
// registry row is the control that shows the replacement reaches the second root read.
func TestHandoffPredecessorMismatchOrder(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	drain := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, key: "drain-1", revision: 3}
	l := newLayout(hpScope)
	registryLoc := l.location(lifetimesName)

	tests := []struct {
		name string
		// edit changes the fixture, which has no clear, before install.
		edit  func(f *hpFixture)
		kind  errors.Type
		reads int
	}{
		{
			// The same bytes and schedule that observePendingClear, with a clear enrolled, reports as a replaced root.
			name: "Error: prior registry refused before a root replaced during its read",
			edit: func(f *hpFixture) { f.registry = f.prior },
			kind: errors.TypePreconditionFailed, reads: 4,
		},
		{
			name: "Error: provider root replaced during a matching registry read",
			kind: errors.TypeTemporaryUnavailable, reads: 5,
		},
	}
	for _, test := range tests {
		f := newHPFixture(t, ctx, drain)
		if test.edit != nil {
			test.edit(f)
		}
		s := &hpStore{objects: map[string]hpObject{}}
		w := &pcStore{hpStore: s}
		p, err := canonicalPool(ctx, func() blob.Store { return w }, hpScope, hpCapacity)
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		f.install(t, s, p)
		s.onGet = func(s *hpStore, location string) {
			if location == registryLoc {
				s.set(p.root, s.objects[p.root].data)
			}
		}
		var journal []pcRead
		w.journal = &journal

		got, err := p.observePredecessor(ctx, f.tx)
		order := []string{p.root, p.slot(f.tx).cell, l.location(statusName(f.tx)), registryLoc, p.root}
		var read []string
		for _, r := range journal {
			read = append(read, r.location)
		}
		if err == nil {
			t.Errorf("%s: got err == nil, want err != nil", test.name)
			continue
		}
		// PreconditionFailed abandons the observation; TemporaryUnavailable retries a fresh one.
		if d := errors.Details(err); errors.Type(d.GetKind()) != test.kind || d.GetPermanent() {
			t.Errorf("%s: got %v (permanent %t), want a retryable %v", test.name, err, d.GetPermanent(), test.kind)
		}
		if got.tx != "" || got.ticket != "" || got.root != "" || got.status != "" || got.registry != "" || got.cleared != nil {
			t.Errorf("%s: a refusal returned the observation %+v, want the zero value", test.name, got)
		}
		if !slices.Equal(read, order[:test.reads]) || s.other != 0 {
			t.Errorf("%s: read %v with %d other requests, want %v and none", test.name, read, s.other, order[:test.reads])
		}
	}
}
