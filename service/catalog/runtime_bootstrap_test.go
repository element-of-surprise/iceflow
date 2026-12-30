package catalog_test

// Runtime tests of catalog.Bootstrap against the fake Blob backend of fakeblob_test.go and the signed genesis fixture
// of genesisfixture_test.go. They complement the StageB behavior gates: the stored genesis is compared byte for byte
// with the independent fixture's graph, every physical send of the current pointer by any process must be the complete
// genesis pointer of a snapshot already stored, and bootstraps are interrupted, resumed, abandoned, raced and outlived
// by their authorization. They were written after the implementation; they are not test-first evidence.

import (
	"bytes"
	"encoding/hex"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	rbCurrent     = "catalog/current.pb"
	rbLifetimes   = "control/lifetimes.pb"
	rbPublication = "control/publication"
	rbGCLease     = "maintenance/gc-lease"
	rbReceipts    = "control/genesis/receipts/"
)

func rbSnapshot(id model.SnapshotID) string {
	return "catalog/snapshots/" + id.String() + ".pb"
}

// rbRef returns the runtime reference of a fixture object.
func rbRef(t *testing.T, o genesisObject) model.ObjectRef {
	t.Helper()
	raw, err := hex.DecodeString(o.Sha256)
	if err != nil || len(raw) != len(model.Digest{}) {
		t.Fatalf("rbRef(%s): digest %q is not SHA-256 hex", o.Rel, o.Sha256)
	}
	var d model.Digest
	copy(d[:], raw)
	return model.ObjectRef{Location: o.Location, Digest: d, Size: int64(len(o.Raw))}
}

// rbArgs returns the Bootstrap arguments of g's genesis with snapshot id.
func rbArgs(t *testing.T, g *genesisFixture, id string) catalog.GenesisArgs {
	t.Helper()
	return catalog.GenesisArgs{
		Authorization: rbRef(t, g.AuthObject), Generation: rbRef(t, g.GenObject), Snapshot: modelID(t, model.ParseSnapshotID, id),
	}
}

// rbOpen opens a catalog process and returns it with the name of its fake client.
func rbOpen(e *rtEnv) (*catalog.Store, string) {
	s := e.open()
	return s, e.lastClient()
}

// rbPointer independently encodes the genesis pointer of g's generation to snapshot id, whose stored bytes are
// snapshot.
func rbPointer(t *testing.T, g *genesisFixture, id model.SnapshotID, snapshot []byte) genesisObject {
	t.Helper()
	return g.encode(t, rbCurrent, &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Genesis{Genesis: &storage.GenesisPointer{
			SnapshotId: id.String(), SnapshotLocation: genesisLocation(g.Scope, rbSnapshot(id)),
			SnapshotSha256: sha(snapshot), GenerationRecord: g.GenObject.ref(),
		}},
	}, true)
}

// rbCandidate is a genesis a test allows a process to propose as the current pointer.
type rbCandidate struct {
	g  *genesisFixture
	id model.SnapshotID
}

// rbPointerSends checks every physical send of the current pointer by any process, and the stored pointer. Each send
// must be an unleased If-None-Match create of the complete genesis pointer of a candidate, naming by its exact bytes a
// snapshot stored before the send; the stored pointer, if any, must be one of those. No process may send a
// placeholder, an empty pointer or a pointer to a snapshot not yet stored.
func rbPointerSends(t *testing.T, e *rtEnv, candidates ...rbCandidate) string {
	t.Helper()
	events := e.fb.events()
	current := e.fb.name(rbCurrent)
	for _, ev := range events {
		r := ev.Request
		if ev.Kind != fakeSent || r.Op != fakePut || r.Name != current {
			continue
		}
		if !r.IfNoneMatch || r.IfMatch != "" || r.Lease != blob.LeaseID(uuid.Nil()) {
			return fmt.Sprintf("pointer send #%d by %s is not an unleased If-None-Match create", ev.Seq, r.Client)
		}
		if !slices.ContainsFunc(candidates, func(c rbCandidate) bool { return rbSent(t, e, events, ev, c) }) {
			return fmt.Sprintf("pointer send #%d by %s of %d bytes is not the complete genesis pointer of a candidate whose snapshot was stored before it", ev.Seq, r.Client, r.Size)
		}
	}
	stored, ok := e.fb.object(rbCurrent)
	if !ok {
		return ""
	}
	for _, c := range candidates {
		if snap, ok := e.fb.object(rbSnapshot(c.id)); ok && bytes.Equal(stored.Data, rbPointer(t, c.g, c.id, snap.Data).Raw) {
			return ""
		}
	}
	return "the stored current pointer is not the complete genesis pointer of a candidate"
}

// rbSent reports whether send carried c's complete genesis pointer, naming its snapshot's stored bytes, after the
// snapshot was stored.
func rbSent(t *testing.T, e *rtEnv, events []fakeEvent, send fakeEvent, c rbCandidate) bool {
	t.Helper()
	name := e.fb.name(rbSnapshot(c.id))
	stored := slices.ContainsFunc(events, func(ev fakeEvent) bool {
		return ev.Seq < send.Seq && ev.Request.Name == name &&
			(ev.Kind == fakeExternal || ev.Kind == fakeApplied && ev.Status == http.StatusCreated)
	})
	snap, ok := e.fb.object(rbSnapshot(c.id))
	if !stored || !ok {
		return false
	}
	p := rbPointer(t, c.g, c.id, snap.Data)
	return send.Request.Size == int64(len(p.Raw)) && hex.EncodeToString(send.Request.Digest[:]) == p.Sha256
}

// rbUnbootstrapped checks that no current pointer exists and that a new process, with only reads, finds no catalog
// rather than an empty one.
func rbUnbootstrapped(t *testing.T, e *rtEnv, id model.SnapshotID) string {
	t.Helper()
	if _, ok := e.fb.object(rbCurrent); ok {
		return "got a current pointer, want none"
	}
	s := e.open()
	before := len(e.sent())
	_, err := s.Current(t.Context())
	if msg := rtCheckErr(err, true, errors.TypeNotFound, rtAnyPermanence); msg != "" {
		return "Current: " + msg
	}
	if _, err := s.At(t.Context(), id); err == nil {
		return "At: got err == nil for an unbootstrapped catalog"
	}
	return rtOnlyReads(e.sent()[before:])
}

// rbCurrentIs checks that a new process's current view is the genesis snapshot id.
func rbCurrentIs(t *testing.T, e *rtEnv, id model.SnapshotID) string {
	t.Helper()
	v, err := e.open().Current(t.Context())
	switch {
	case err != nil:
		return fmt.Sprintf("Current: got err == %v, want err == nil", err)
	case v.Snapshot.GetID() != id || v.Snapshot.GetSequence() != 0:
		return fmt.Sprintf("Current: got snapshot %s sequence %d, want genesis %s", v.Snapshot.GetID(), v.Snapshot.GetSequence(), id)
	}
	return ""
}

// rbStored checks that every object is stored with exactly its bytes.
func rbStored(e *rtEnv, objects []genesisObject) string {
	for _, o := range objects {
		got, ok := e.fb.object(o.Rel)
		switch {
		case !ok:
			return fmt.Sprintf("%s is missing", o.Rel)
		case !bytes.Equal(got.Data, o.Raw):
			return fmt.Sprintf("%s holds other bytes than the independent fixture's", o.Rel)
		}
	}
	return ""
}

// rbGenesisStore checks the stored genesis graph with the independent verifier.
func rbGenesisStore(t *testing.T, e *rtEnv) error {
	read := func(rel string) ([]byte, bool) {
		o, ok := e.fb.object(rel)
		return o.Data, ok
	}
	return checkGenesisStore(t.Context(), e.trust, e.genesis.Scope, read)
}

// rbPuts returns the names, relative to the scope prefix, of the Puts in reqs, in order.
func rbPuts(e *rtEnv, reqs []fakeRequest) []string {
	var out []string
	for _, r := range reqs {
		if r.Op == fakePut {
			out = append(out, strings.TrimPrefix(r.Name, e.fb.base))
		}
	}
	return out
}

// rbPointerCreates counts the pointer creates the backend applied.
func rbPointerCreates(e *rtEnv) int {
	n := 0
	for _, ev := range e.fb.journal(fakeApplied, e.fb.on(fakePut, rbCurrent)) {
		if ev.Status == http.StatusCreated {
			n++
		}
	}
	return n
}

func TestRuntimeBootstrap(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		opts rtOptions
		// inputs returns the objects uploaded before Bootstrap; nil uploads the authorization and generation.
		inputs func(t *testing.T, e *rtEnv) []genesisObject
		// prepare changes the arguments or arms faults after the upload.
		prepare  func(t *testing.T, e *rtEnv, args *catalog.GenesisArgs)
		wantErr  bool
		wantType errors.Type
		perm     rtPermanence
		verify   rtVerify
		// noRequests requires a failure before any request.
		noRequests bool
		// pointerSends is the number of pointer creates a success sends, 1 when zero.
		pointerSends int
	}{
		{name: "Success: the stored genesis is the independent fixture's graph, byte for byte", verify: rtAccepted},
		{
			name: "Success: a dropped pointer create is read back absent and resent once",
			prepare: func(t *testing.T, e *rtEnv, _ *catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Reply: fakeDropped})
			},
			verify:       rtAccepted,
			pointerSends: 2,
		},
		{
			name: "Success: an applied pointer create whose answer was lost is recognized by its readback",
			prepare: func(t *testing.T, e *rtEnv, _ *catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Reply: fakeLost})
			},
			verify: rtAccepted,
		},
		{
			// How a missing Bootstrap input is classified is an open contract question; only its effects are required.
			name:    "Error: an authorization never uploaded writes nothing",
			inputs:  func(t *testing.T, e *rtEnv) []genesisObject { return []genesisObject{e.genesis.GenObject} },
			wantErr: true,
		},
		{
			name:    "Error: a generation never uploaded writes nothing",
			inputs:  func(t *testing.T, e *rtEnv) []genesisObject { return []genesisObject{e.genesis.AuthObject} },
			wantErr: true,
		},
		{
			name: "Error: an authentic signature over another body writes nothing",
			inputs: func(t *testing.T, e *rtEnv) []genesisObject {
				rtResign(t, e.genesis)
				return e.genesis.inputs()
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtRefused,
		},
		{
			name:     "Error: a revoked signing key writes nothing",
			prepare:  func(t *testing.T, e *rtEnv, _ *catalog.GenesisArgs) { e.trust.revoke(e.genesis.Signer.kid) },
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
			verify:   rtRefused,
		},
		{
			name:     "Error: an unsigned authorization writes nothing",
			opts:     rtOptions{genesis: genesisOptions{Unsigned: true}},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: an authentic authorization of another account writes nothing",
			opts: rtOptions{genesis: genesisOptions{Fault: func(m proto.Message) {
				if b, ok := m.(*storage.AuthorizationBody); ok {
					b.Catalog.Account = "otheraccount"
				}
			}}},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: an authorization replaced by other authentic bytes writes nothing",
			inputs: func(t *testing.T, e *rtEnv) []genesisObject {
				other := proto.Clone(e.genesis.Auth).(*storage.AuthorizationRecord)
				other.Body.Reason = "another authorization body"
				other.Signature = proto.String(e.genesis.Signer.sign(t, other.Body))
				return rtReplace(e.genesis.inputs(), e.genesis.encode(t, e.genesis.AuthObject.Rel, other, false))
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: arguments naming another uploaded authorization write nothing",
			prepare: func(t *testing.T, e *rtEnv, args *catalog.GenesisArgs) {
				other := newGenesisFixture(t, e.genesis.Signer, fakeEpoch, genesisOptions{})
				e.seed(other.inputs())
				args.Authorization = rbRef(t, other.AuthObject)
			},
			wantErr:  true,
			wantType: errors.TypeInvalidArgument,
			perm:     rtPermanent,
			verify:   rtAccepted,
		},
		{
			name: "Error: a generation reference under another prefix is refused before any request",
			prepare: func(t *testing.T, e *rtEnv, args *catalog.GenesisArgs) {
				scope := proto.Clone(e.genesis.Scope).(*storage.Scope)
				scope.Prefix = "elsewhere"
				args.Generation.Location = genesisLocation(scope, e.genesis.GenObject.Rel)
			},
			wantErr:    true,
			wantType:   errors.TypeInvalidArgument,
			perm:       rtPermanent,
			noRequests: true,
		},
		{
			name: "Error: an unavailable signature service is retryable and writes nothing",
			prepare: func(t *testing.T, e *rtEnv, _ *catalog.GenesisArgs) {
				e.sigs.setFail(errors.E(t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable,
					errors.New("rt signatures: key service unavailable")))
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
			verify:   rtUnanswered,
		},
		{
			name: "Error: a reset authorization read is retryable and writes nothing",
			prepare: func(t *testing.T, e *rtEnv, _ *catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, e.genesis.AuthObject.Rel), Body: fakeBodyReset, BodyAt: 1})
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
		{
			name: "Error: no connection for the pointer existence check is retryable and writes nothing",
			prepare: func(t *testing.T, e *rtEnv, _ *catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rbCurrent), Unsent: fakeNoConnection})
			},
			wantErr:  true,
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
			verify:   rtAccepted,
		},
	}

	provisions := []string{rbPublication, rbGCLease, rbLifetimes}
	slices.Sort(provisions)
	for _, test := range tests {
		e := newRTEnv(t, test.opts)
		inputs := e.genesis.inputs()
		if test.inputs != nil {
			inputs = test.inputs(t, e)
		}
		e.seed(inputs)
		// The fixture's graph at this instant, under its fresh snapshot ID, is exactly what Bootstrap now must store.
		gr := e.genesis.initialized(t, bcCommitted(e))
		args := rbArgs(t, e.genesis, gr.SnapshotID)
		s := e.open()
		if test.prepare != nil {
			test.prepare(t, e, &args)
		}
		before := len(e.sent())

		view, err := s.Bootstrap(t.Context(), args)
		if msg := rtCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeBootstrap(%s): %s", test.name, msg)
			continue
		}
		sent := e.sent()[before:]
		if msg := rtVerified(e, test.verify); msg != "" {
			t.Errorf("TestRuntimeBootstrap(%s): %s", test.name, msg)
		}
		if authentications, checks := e.access.calls(); authentications != 0 || checks != 0 || e.refuse.calls() != 0 {
			t.Errorf("TestRuntimeBootstrap(%s): got %d authentications, %d access checks and %d publisher or closure calls, want none: the signed authorization is the authority", test.name, authentications, checks, e.refuse.calls())
		}
		if msg := rbPointerSends(t, e, rbCandidate{e.genesis, args.Snapshot}); msg != "" {
			t.Errorf("TestRuntimeBootstrap(%s): %s", test.name, msg)
		}
		if err != nil {
			switch {
			case test.noRequests && len(sent) != 0:
				t.Errorf("TestRuntimeBootstrap(%s): got requests %v, want none", test.name, rtOps(sent))
			case rtOnlyReads(sent) != "":
				t.Errorf("TestRuntimeBootstrap(%s): %s", test.name, rtOnlyReads(sent))
			}
			if msg := rbUnbootstrapped(t, e, args.Snapshot); msg != "" {
				t.Errorf("TestRuntimeBootstrap(%s): after the failure: %s", test.name, msg)
			}
			continue
		}

		// Genesis write order: receipt, snapshot, the three provisions, each created once, then the pointer.
		puts := rbPuts(e, sent)
		pointerSends := max(test.pointerSends, 1)
		if len(puts) != 5+pointerSends || puts[0] != gr.Receipt.Rel || puts[1] != gr.Snapshot.Rel ||
			!slices.Equal(slices.Sorted(slices.Values(puts[2:5])), provisions) ||
			slices.ContainsFunc(puts[5:], func(p string) bool { return p != rbCurrent }) {
			t.Errorf("TestRuntimeBootstrap(%s): got Puts %v, want the receipt, the snapshot, the provisions, then %d pointer creates", test.name, puts, pointerSends)
		}
		if n := rbPointerCreates(e); n != 1 {
			t.Errorf("TestRuntimeBootstrap(%s): got %d applied pointer creates, want 1", test.name, n)
		}
		pointer, _ := e.fb.object(rbCurrent)
		switch {
		case view.Snapshot.GetID() != args.Snapshot || view.Snapshot.GetSequence() != 0:
			t.Errorf("TestRuntimeBootstrap(%s): got view of snapshot %s sequence %d, want genesis %s", test.name, view.Snapshot.GetID(), view.Snapshot.GetSequence(), args.Snapshot)
		case view.ETag != pointer.ETag:
			t.Errorf("TestRuntimeBootstrap(%s): got view ETag %s, want the stored pointer's %s", test.name, view.ETag, pointer.ETag)
		}
		if msg := rbStored(e, gr.Objects); msg != "" {
			t.Errorf("TestRuntimeBootstrap(%s): %s", test.name, msg)
		}
		if err := rbGenesisStore(t, e); err != nil {
			t.Errorf("TestRuntimeBootstrap(%s): stored genesis: %v", test.name, err)
		}
	}
}

// rbLeft is what an interrupted first Bootstrap left behind.
type rbLeft uint8

const (
	// rbNothing is no stored snapshot: a retry with the same arguments may still create it.
	rbNothing rbLeft = iota
	// rbOrphan is a stored snapshot without a pointer: its ID is spent and only a fresh one bootstraps.
	rbOrphan
	// rbCreated is a created pointer the first Bootstrap could not confirm.
	rbCreated
)

// TestRuntimeBootstrapLatePointer delivers the original create between absent readback and the resend. Failure to
// read back the rejected resend cannot settle the first send. A fresh Bootstrap recognizes its actual effect.
func TestRuntimeBootstrapLatePointer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	tests := []struct {
		name    string
		wantErr bool
	}{
		{"Success: matching readback recognizes earlier send", false},
		{"Error: unavailable readback cannot settle earlier send", true},
	}
	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		e.seed(e.genesis.inputs())
		args := rbArgs(t, e.genesis, uuid.New().String())
		store := e.open()
		first := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Hold: true})
		second := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Stall: true})
		reads := 0
		if test.wantErr {
			e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
				if r.Op != fakeGet || r.Name != e.fb.name(rbCurrent) {
					return false
				}
				reads++
				return reads == 3
			}, Unsent: fakeNoConnection})
		}
		g := context.Pool(ctx).Group()
		var err error
		g.Go(ctx, func(ctx context.Context) error { _, err = store.Bootstrap(ctx, args); return nil })
		first.InFlight()
		first.Respond(fakeLost)
		second.Stalled()
		applied := first.Apply()
		second.Send()
		if join := g.Wait(ctx); join != nil {
			t.Fatal(join)
		}
		if msg := rtCheckErr(err, test.wantErr, errors.TypeIndeterminateCommit, rtRetryable); msg != "" || applied.Status != http.StatusCreated {
			t.Fatalf("%s: late apply HTTP %d; Bootstrap: %s", test.name, applied.Status, msg)
		}
		writes := func() int { return len(e.fb.journal(fakeSent, e.fb.on(fakePut, rbCurrent))) }
		if writes() != 2 {
			t.Fatalf("expected exactly two pointer sends, got %d", writes())
		}
		if _, err := e.open().Bootstrap(ctx, args); err != nil || writes() != 2 {
			t.Fatalf("fresh recognition: %v, %d pointer sends", err, writes())
		}
	}
}

// TestRuntimeBootstrapResendWindow verifies the authorization window again even though the dispatcher's freshness
// window still allows a second send. Expiry cannot establish whether the earlier create applied.
func TestRuntimeBootstrapResendWindow(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newRTEnv(t, rtOptions{genesis: genesisOptions{ExpiresAt: 20 * time.Second}})
	e.seed(e.genesis.inputs())
	args := rbArgs(t, e.genesis, uuid.New().String())
	store := e.open()
	first := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Hold: true})
	g := context.Pool(ctx).Group()
	var err error
	g.Go(ctx, func(ctx context.Context) error { _, err = store.Bootstrap(ctx, args); return nil })
	first.InFlight()
	e.fb.clock.Advance(21 * time.Second)
	first.Respond(fakeDropped)
	if join := g.Wait(ctx); join != nil {
		t.Fatal(join)
	}
	if msg := rtCheckErr(err, true, errors.TypeIndeterminateCommit, rtRetryable); msg != "" {
		t.Fatal(msg)
	}
	if _, exists := e.fb.object(rbCurrent); exists || len(e.fb.journal(fakeSent, e.fb.on(fakePut, rbCurrent))) != 1 {
		t.Fatal("expired authorization allowed a pointer resend")
	}
}

// TestRuntimeBootstrapResume interrupts a first Bootstrap at each stage, then has a restarted process retry, first with
// the same arguments and, when the snapshot ID is spent, with a fresh one. Provisions the first attempt created are
// accepted as identical, never rewritten, and the first attempt's orphans stay as they are.
func TestRuntimeBootstrapResume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// fault arms the faults that interrupt the first Bootstrap with args.
		fault    func(e *rtEnv, args catalog.GenesisArgs)
		wantType errors.Type
		perm     rtPermanence
		left     rbLeft
	}{
		{
			name: "the receipt create had no connection",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
					return r.Op == fakePut && strings.HasPrefix(r.Name, e.fb.base+rbReceipts)
				}, Unsent: fakeNoConnection})
			},
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
		{
			name: "the snapshot create had no connection",
			fault: func(e *rtEnv, args catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbSnapshot(args.Snapshot)), Unsent: fakeNoConnection})
			},
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
		{
			name: "the GC lease anchor create had no connection",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbGCLease), Unsent: fakeNoConnection})
			},
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
			left:     rbOrphan,
		},
		{
			name: "Error: unsent pointer resend cannot settle an earlier dropped send",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Reply: fakeDropped})
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Unsent: fakeNoConnection})
			},
			wantType: errors.TypeIndeterminateCommit, perm: rtRetryable, left: rbOrphan,
		},
		{
			name: "the registry create had no connection",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbLifetimes), Unsent: fakeNoConnection})
			},
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
			left:     rbOrphan,
		},
		{
			name: "the pointer create had no connection",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Unsent: fakeNoConnection})
			},
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
			left:     rbOrphan,
		},
		{
			name: "the pointer create was dropped twice",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Reply: fakeDropped})
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Reply: fakeDropped})
			},
			wantType: errors.TypeIndeterminateCommit,
			left:     rbOrphan,
		},
		{
			name: "the pointer create applied but its answer and the readback were lost",
			fault: func(e *rtEnv, _ catalog.GenesisArgs) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Reply: fakeLost})
				// The first pointer read is the existence check; the second is the readback.
				reads := 0
				e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
					if r.Op == fakeGet && r.Name == e.fb.name(rbCurrent) {
						reads++
						return reads == 2
					}
					return false
				}, Unsent: fakeNoConnection})
			},
			wantType: errors.TypeIndeterminateCommit,
			left:     rbCreated,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newRTEnv(t, rtOptions{})
		e.seed(e.genesis.inputs())
		first := rbArgs(t, e.genesis, uuid.New().String())
		test.fault(e, first)

		_, err := e.open().Bootstrap(ctx, first)
		if msg := rtCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeBootstrapResume(%s): first Bootstrap: %s", test.name, msg)
			continue
		}
		orphan, snapshotStored := e.fb.object(rbSnapshot(first.Snapshot))
		_, pointerStored := e.fb.object(rbCurrent)
		if snapshotStored != (test.left != rbNothing) || pointerStored != (test.left == rbCreated) {
			t.Errorf("TestRuntimeBootstrapResume(%s): first Bootstrap left snapshot %t and pointer %t", test.name, snapshotStored, pointerStored)
			continue
		}
		if test.left != rbCreated {
			if msg := rbUnbootstrapped(t, e, first.Snapshot); msg != "" {
				t.Errorf("TestRuntimeBootstrapResume(%s): after the first Bootstrap: %s", test.name, msg)
			}
		}
		kept := map[string]blob.ETag{}
		for _, rel := range []string{rbPublication, rbGCLease, rbLifetimes} {
			if o, ok := e.fb.object(rel); ok {
				kept[rel] = o.ETag
			}
		}

		// A restarted process retries later with the same arguments.
		e.fb.clock.Advance(time.Second)
		before := len(e.sent())
		_, err = e.open().Bootstrap(ctx, first)
		sent := e.sent()[before:]
		winner := first
		candidates := []rbCandidate{{e.genesis, first.Snapshot}}
		switch test.left {
		case rbNothing:
			if err != nil {
				t.Errorf("TestRuntimeBootstrapResume(%s): same-argument retry: got err == %v, want err == nil", test.name, err)
				continue
			}
		case rbCreated:
			if err != nil {
				t.Errorf("TestRuntimeBootstrapResume(%s): same-argument retry: got err == %v, want the created genesis recognized", test.name, err)
				continue
			}
			if msg := rtOnlyReads(sent); msg != "" {
				t.Errorf("TestRuntimeBootstrapResume(%s): same-argument retry: %s", test.name, msg)
			}
		case rbOrphan:
			// GenesisArgs documents that a snapshot ID is never reused, even when the catalog was never bootstrapped.
			if msg := rtCheckErr(err, true, errors.TypeAlreadyExists, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeBootstrapResume(%s): same-argument retry: %s", test.name, msg)
			}
			if n := rtOps(sent)[fakePut]; slices.Contains(rbPuts(e, sent), rbCurrent) {
				t.Errorf("TestRuntimeBootstrapResume(%s): same-argument retry sent a pointer create among %d Puts", test.name, n)
			}
			if got, ok := e.fb.object(rbSnapshot(first.Snapshot)); !ok || got.ETag != orphan.ETag {
				t.Errorf("TestRuntimeBootstrapResume(%s): same-argument retry changed the first attempt's snapshot", test.name)
			}
			if msg := rbUnbootstrapped(t, e, first.Snapshot); msg != "" {
				t.Errorf("TestRuntimeBootstrapResume(%s): after the same-argument retry: %s", test.name, msg)
			}
			winner = rbArgs(t, e.genesis, uuid.New().String())
			candidates = append(candidates, rbCandidate{e.genesis, winner.Snapshot})
			if _, err := e.open().Bootstrap(ctx, winner); err != nil {
				t.Errorf("TestRuntimeBootstrapResume(%s): fresh-ID retry: got err == %v, want err == nil", test.name, err)
				continue
			}
			if got, ok := e.fb.object(rbSnapshot(first.Snapshot)); !ok || got.ETag != orphan.ETag {
				t.Errorf("TestRuntimeBootstrapResume(%s): fresh-ID retry changed the first attempt's orphan snapshot", test.name)
			}
		}

		for rel, etag := range kept {
			if got, _ := e.fb.object(rel); got.ETag != etag {
				t.Errorf("TestRuntimeBootstrapResume(%s): %s the first attempt created was rewritten", test.name, rel)
			}
		}
		if msg := rbCurrentIs(t, e, winner.Snapshot); msg != "" {
			t.Errorf("TestRuntimeBootstrapResume(%s): %s", test.name, msg)
		}
		if msg := rbPointerSends(t, e, candidates...); msg != "" {
			t.Errorf("TestRuntimeBootstrapResume(%s): %s", test.name, msg)
		}
		if n := rbPointerCreates(e); n != 1 {
			t.Errorf("TestRuntimeBootstrapResume(%s): got %d applied pointer creates, want 1", test.name, n)
		}
		if err := rbGenesisStore(t, e); err != nil {
			t.Errorf("TestRuntimeBootstrapResume(%s): stored genesis: %v", test.name, err)
		}
	}
}

// rbLate is when the backend applies the pointer create of an abandoned Bootstrap.
type rbLate uint8

const (
	// rbLateBeforeRetry applies it before a retry with the same arguments.
	rbLateBeforeRetry rbLate = iota
	// rbLateAfterRetry applies it after a retry with a fresh snapshot ID created the pointer.
	rbLateAfterRetry
	// rbLateNever drops it.
	rbLateNever
)

// TestRuntimeBootstrapAbandoned abandons a Bootstrap while its pointer create is in flight. The abandoned Bootstrap is
// unresolved, never failed; the late create is recognized by a same-argument retry, and never replaces a pointer a
// fresh-ID retry created first.
func TestRuntimeBootstrapAbandoned(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		late rbLate
	}{
		{name: "a late create of the abandoned pointer is recognized by a same-argument retry", late: rbLateBeforeRetry},
		{name: "a fresh-ID retry wins and the abandoned create applies later without replacing it", late: rbLateAfterRetry},
		{name: "an abandoned create that never applies leaves the catalog unbootstrapped", late: rbLateNever},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newRTEnv(t, rtOptions{})
		e.seed(e.genesis.inputs())
		first := rbArgs(t, e.genesis, uuid.New().String())
		s := e.open()
		held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbCurrent), Hold: true})

		bctx, cancel := context.WithCancel(ctx)
		var err error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(context.Context) error {
			_, err = s.Bootstrap(bctx, first)
			return nil
		})
		held.InFlight()
		cancel()
		if werr := g.Wait(ctx); werr != nil {
			t.Fatalf("TestRuntimeBootstrapAbandoned(%s): %v", test.name, werr)
		}
		if msg := rtCheckErr(err, true, errors.TypeIndeterminateCommit, rtAnyPermanence); msg != "" {
			t.Errorf("TestRuntimeBootstrapAbandoned(%s): abandoned Bootstrap: %s", test.name, msg)
		}
		if !held.Abandoned() {
			t.Errorf("TestRuntimeBootstrapAbandoned(%s): the pointer create was answered, want it abandoned", test.name)
		}

		winner := first
		candidates := []rbCandidate{{e.genesis, first.Snapshot}}
		switch test.late {
		case rbLateBeforeRetry:
			if ev := held.Apply(); ev.Status != http.StatusCreated {
				t.Fatalf("TestRuntimeBootstrapAbandoned(%s): the late create got status %d, want 201", test.name, ev.Status)
			}
			held.Respond(fakeAnswered)
			before := len(e.sent())
			if _, err := e.open().Bootstrap(ctx, first); err != nil {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): same-argument retry: got err == %v, want err == nil", test.name, err)
			}
			if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): same-argument retry: %s", test.name, msg)
			}
		case rbLateAfterRetry:
			winner = rbArgs(t, e.genesis, uuid.New().String())
			candidates = append(candidates, rbCandidate{e.genesis, winner.Snapshot})
			if _, err := e.open().Bootstrap(ctx, winner); err != nil {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): fresh-ID retry: got err == %v, want err == nil", test.name, err)
			}
			if ev := held.Apply(); ev.Status != http.StatusConflict {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): the late create got status %d, want 409", test.name, ev.Status)
			}
			held.Respond(fakeAnswered)
			before := len(e.sent())
			_, err := e.open().Bootstrap(ctx, first)
			if msg := rtCheckErr(err, true, errors.TypeAlreadyExists, rtPermanent); msg != "" {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): same-argument retry after the fresh genesis: %s", test.name, msg)
			}
			if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): same-argument retry after the fresh genesis: %s", test.name, msg)
			}
		case rbLateNever:
			held.Respond(fakeDropped)
			if msg := rbUnbootstrapped(t, e, first.Snapshot); msg != "" {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): %s", test.name, msg)
			}
			winner = rbArgs(t, e.genesis, uuid.New().String())
			candidates = append(candidates, rbCandidate{e.genesis, winner.Snapshot})
			if _, err := e.open().Bootstrap(ctx, winner); err != nil {
				t.Errorf("TestRuntimeBootstrapAbandoned(%s): fresh-ID retry: got err == %v, want err == nil", test.name, err)
			}
		}

		if msg := rbCurrentIs(t, e, winner.Snapshot); msg != "" {
			t.Errorf("TestRuntimeBootstrapAbandoned(%s): %s", test.name, msg)
		}
		if msg := rbPointerSends(t, e, candidates...); msg != "" {
			t.Errorf("TestRuntimeBootstrapAbandoned(%s): %s", test.name, msg)
		}
		if n := rbPointerCreates(e); n != 1 {
			t.Errorf("TestRuntimeBootstrapAbandoned(%s): got %d applied pointer creates, want 1", test.name, n)
		}
		if err := rbGenesisStore(t, e); err != nil {
			t.Errorf("TestRuntimeBootstrapAbandoned(%s): stored genesis: %v", test.name, err)
		}
	}
}

// TestRuntimeBootstrapWindowEnds ends the authorization's window while a provision create is in flight: the pointer is
// never sent, the catalog stays unbootstrapped, and no later process bootstraps it with that authorization.
func TestRuntimeBootstrapWindowEnds(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	e := newRTEnv(t, rtOptions{})
	e.seed(e.genesis.inputs())
	args := rbArgs(t, e.genesis, uuid.New().String())
	s := e.open()
	held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, rbLifetimes), Hold: true})

	var err error
	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		_, err = s.Bootstrap(ctx, args)
		return nil
	})
	held.InFlight()
	e.fb.clock.Advance(2 * time.Hour)
	held.Apply()
	held.Respond(fakeAnswered)
	if werr := g.Wait(ctx); werr != nil {
		t.Fatalf("TestRuntimeBootstrapWindowEnds: %v", werr)
	}
	if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
		t.Errorf("TestRuntimeBootstrapWindowEnds: %s", msg)
	}
	if n := len(e.fb.journal(fakeSent, e.fb.on(fakePut, rbCurrent))); n != 0 {
		t.Errorf("TestRuntimeBootstrapWindowEnds: got %d pointer sends, want none after the window ended", n)
	}
	if msg := rbUnbootstrapped(t, e, args.Snapshot); msg != "" {
		t.Errorf("TestRuntimeBootstrapWindowEnds: %s", msg)
	}

	before := len(e.sent())
	_, err = e.open().Bootstrap(ctx, rbArgs(t, e.genesis, uuid.New().String()))
	if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
		t.Errorf("TestRuntimeBootstrapWindowEnds: fresh-ID retry: %s", msg)
	}
	if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
		t.Errorf("TestRuntimeBootstrapWindowEnds: fresh-ID retry: %s", msg)
	}
}

// TestRuntimeBootstrapExisting calls Bootstrap over existing control state it must never overwrite or repair.
func TestRuntimeBootstrapExisting(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// state returns the existing objects, given the graph whose snapshot ID Bootstrap is called with.
		state    func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject
		prepare  func(t *testing.T, e *rtEnv)
		wantType errors.Type
		perm     rtPermanence
	}{
		{
			name: "Error: another authorized genesis is current",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				other := newGenesisFixture(t, e.genesis.Signer, fakeEpoch, genesisOptions{})
				return append(e.genesis.inputs(), other.initialized(t, fakeEpoch).Objects...)
			},
			wantType: errors.TypeAlreadyExists,
			perm:     rtPermanent,
		},
		{
			name: "Error: an undecodable current pointer is never replaced",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				return append(e.genesis.inputs(), genesisObject{Rel: rbCurrent, Raw: []byte("not a current record")})
			},
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: a zero-byte current pointer is never taken for an absent one",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				return append(e.genesis.inputs(), genesisObject{Rel: rbCurrent, Raw: []byte{}})
			},
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: the genesis of these arguments whose snapshot is missing is never repaired",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				return rtWithout(gr.Objects, gr.Snapshot.Rel)
			},
			wantType: errors.TypeCorruptMetadata,
			perm:     rtPermanent,
		},
		{
			name: "Error: a reset read of an existing pointer is retryable",
			state: func(t *testing.T, e *rtEnv, gr genesisGraph) []genesisObject {
				return e.genesis.initialized(t, fakeEpoch).Objects
			},
			prepare: func(t *testing.T, e *rtEnv) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, rbCurrent), Body: fakeBodyReset, BodyAt: 1})
			},
			wantType: errors.TypeTemporaryUnavailable,
			perm:     rtRetryable,
		},
	}

	for _, test := range tests {
		e := newRTEnv(t, rtOptions{})
		gr := e.genesis.initialized(t, bcCommitted(e))
		objects := test.state(t, e, gr)
		etags := e.seed(objects)
		args := rbArgs(t, e.genesis, gr.SnapshotID)
		s := e.open()
		if test.prepare != nil {
			test.prepare(t, e)
		}
		before := len(e.sent())

		_, err := s.Bootstrap(t.Context(), args)
		if msg := rtCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRuntimeBootstrapExisting(%s): %s", test.name, msg)
		}
		if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
			t.Errorf("TestRuntimeBootstrapExisting(%s): %s", test.name, msg)
		}
		for _, o := range objects {
			if got, ok := e.fb.object(o.Rel); !ok || got.ETag != etags[o.Rel] {
				t.Errorf("TestRuntimeBootstrapExisting(%s): %s changed", test.name, o.Rel)
			}
		}
	}
}

// TestRuntimeBootstrapConcurrent races two processes whose pointer creates are both in flight after both found no
// pointer. Exactly one create applies; the winner is recognized whatever answer it gets, the loser fails permanently
// after reading the winner's pointer back, and every process then serves the winner's genesis.
func TestRuntimeBootstrapConcurrent(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// other has the second process bootstrap another authorized genesis of the same scope.
		other bool
		// secondFirst has the backend apply the second process's create first.
		secondFirst bool
		// winnerReply is the winning create's answer; the losing create is answered.
		winnerReply fakeReply
		// winnerAnsweredFirst delivers the winner's answer before the loser's.
		winnerAnsweredFirst bool
	}{
		{name: "the first applied create wins and the loser reads it back", winnerReply: fakeAnswered},
		{name: "the winner's lost answer arrives after the loser's refusal", secondFirst: true, winnerReply: fakeLost},
		{name: "the winner's applied create answered 412 is recognized as its own", winnerReply: fakeRejected, winnerAnsweredFirst: true},
		{name: "another authorized genesis wins", other: true, secondFirst: true, winnerReply: fakeAnswered, winnerAnsweredFirst: true},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newRTEnv(t, rtOptions{})
		e.seed(e.genesis.inputs())
		fixtures := []*genesisFixture{e.genesis, e.genesis}
		if test.other {
			fixtures[1] = newGenesisFixture(t, e.genesis.Signer, fakeEpoch, genesisOptions{})
			e.seed(fixtures[1].inputs())
		}
		current := e.fb.name(rbCurrent)
		var (
			args    [2]catalog.GenesisArgs
			procs   [2]*catalog.Store
			clients [2]string
			held    [2]*fakeArmed
			views   [2]catalog.View
			errs    [2]error
		)
		g := context.Pool(ctx).Group()
		for i := range procs {
			args[i] = rbArgs(t, fixtures[i], uuid.New().String())
			procs[i], clients[i] = rbOpen(e)
			client := clients[i]
			held[i] = e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
				return r.Op == fakePut && r.Name == current && r.Client == client
			}, Hold: true})
			g.Go(ctx, func(ctx context.Context) error {
				views[i], errs[i] = procs[i].Bootstrap(ctx, args[i])
				return nil
			})
			held[i].InFlight()
		}

		win, lose := 0, 1
		if test.secondFirst {
			win, lose = 1, 0
		}
		if ev := held[win].Apply(); ev.Status != http.StatusCreated {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): the winning create got status %d, want 201", test.name, ev.Status)
		}
		if ev := held[lose].Apply(); ev.Status != http.StatusConflict {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): the losing create got status %d, want 409", test.name, ev.Status)
		}
		order := []int{lose, win}
		if test.winnerAnsweredFirst {
			order = []int{win, lose}
		}
		for _, i := range order {
			reply := fakeAnswered
			if i == win {
				reply = test.winnerReply
			}
			held[i].Respond(reply)
		}
		if werr := g.Wait(ctx); werr != nil {
			t.Fatalf("TestRuntimeBootstrapConcurrent(%s): %v", test.name, werr)
		}

		if errs[win] != nil {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): winner: got err == %v, want err == nil", test.name, errs[win])
		} else if views[win].Snapshot.GetID() != args[win].Snapshot {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): winner: got view of %s, want %s", test.name, views[win].Snapshot.GetID(), args[win].Snapshot)
		}
		if msg := rtCheckErr(errs[lose], true, errors.TypeAlreadyExists, rtPermanent); msg != "" {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): loser: %s", test.name, msg)
		}
		for i, client := range clients {
			sends := 0
			for _, r := range e.sent() {
				if r.Op == fakePut && r.Name == current && r.Client == client {
					sends++
				}
			}
			if sends != 1 {
				t.Errorf("TestRuntimeBootstrapConcurrent(%s): process %d sent %d pointer creates, want 1", test.name, i, sends)
			}
		}
		if n := rbPointerCreates(e); n != 1 {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): got %d applied pointer creates, want 1", test.name, n)
		}
		if msg := rbPointerSends(t, e, rbCandidate{fixtures[0], args[0].Snapshot}, rbCandidate{fixtures[1], args[1].Snapshot}); msg != "" {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): %s", test.name, msg)
		}
		for i, p := range procs {
			v, err := p.Current(ctx)
			if err != nil || v.Snapshot.GetID() != args[win].Snapshot {
				t.Errorf("TestRuntimeBootstrapConcurrent(%s): process %d Current: got %s, %v, want the winner's %s", test.name, i, v.Snapshot.GetID(), err, args[win].Snapshot)
			}
		}
		before := len(e.sent())
		_, err := procs[lose].Bootstrap(ctx, args[lose])
		if msg := rtCheckErr(err, true, errors.TypeAlreadyExists, rtPermanent); msg != "" {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): loser again: %s", test.name, msg)
		}
		if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): loser again: %s", test.name, msg)
		}
		if err := rbGenesisStore(t, e); err != nil {
			t.Errorf("TestRuntimeBootstrapConcurrent(%s): stored genesis: %v", test.name, err)
		}
	}
}

// TestRuntimeBootstrapAfterExpiry outlives a bootstrapped genesis's authorization: reads of the genesis, in the
// bootstrapping and a new process, stay valid, while Bootstrap no longer recognizes it as activatable.
func TestRuntimeBootstrapAfterExpiry(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	e := newRTEnv(t, rtOptions{})
	e.seed(e.genesis.inputs())
	args := rbArgs(t, e.genesis, uuid.New().String())
	s := e.open()
	view, err := s.Bootstrap(ctx, args)
	if err != nil {
		t.Fatalf("TestRuntimeBootstrapAfterExpiry: Bootstrap: %v", err)
	}
	pointer, _ := e.fb.object(rbCurrent)

	e.fb.clock.Advance(e.genesis.Auth.Body.ExpiresAt.AsTime().Sub(e.fb.clock.Now()) + time.Hour)
	for i, p := range []*catalog.Store{s, e.open()} {
		before := len(e.sent())
		v, err := p.Current(ctx)
		switch {
		case err != nil:
			t.Errorf("TestRuntimeBootstrapAfterExpiry: process %d Current: got err == %v, want err == nil", i, err)
		case v.Snapshot.GetID() != args.Snapshot || v.ETag != view.ETag:
			t.Errorf("TestRuntimeBootstrapAfterExpiry: process %d Current: got %s at %s, want %s at %s", i, v.Snapshot.GetID(), v.ETag, args.Snapshot, view.ETag)
		}
		snap, err := p.At(ctx, args.Snapshot)
		switch {
		case err != nil:
			t.Errorf("TestRuntimeBootstrapAfterExpiry: process %d At: got err == %v, want err == nil", i, err)
		case snap.GetID() != args.Snapshot || snap.GetSequence() != 0:
			t.Errorf("TestRuntimeBootstrapAfterExpiry: process %d At: got %s sequence %d, want genesis %s", i, snap.GetID(), snap.GetSequence(), args.Snapshot)
		}
		if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
			t.Errorf("TestRuntimeBootstrapAfterExpiry: process %d reads: %s", i, msg)
		}
	}

	if err := rbGenesisStore(t, e); err != nil {
		t.Errorf("TestRuntimeBootstrapAfterExpiry: stored genesis after the authorization expired: %v", err)
	}

	// A cursor over the genesis registers in the lifetime registry, which then is no longer the genesis's.
	r := e.open()
	pinned, err := r.Pin(ctx, e.cursorArgs(args.Snapshot))
	if err != nil {
		t.Errorf("TestRuntimeBootstrapAfterExpiry: cursor Pin of the genesis: got err == %v, want err == nil", err)
	} else {
		if pinned.View.Snapshot.GetID() != args.Snapshot {
			t.Errorf("TestRuntimeBootstrapAfterExpiry: cursor Pin: got view of %s, want %s", pinned.View.Snapshot.GetID(), args.Snapshot)
		}
		if err := r.Release(ctx, catalog.ReleaseArgs{Registration: pinned.Registration}); err != nil {
			t.Errorf("TestRuntimeBootstrapAfterExpiry: Release of the cursor: %v", err)
		}
	}

	before := len(e.sent())
	_, err = e.open().Bootstrap(ctx, args)
	if msg := rtCheckErr(err, true, errors.TypePreconditionFailed, rtPermanent); msg != "" {
		t.Errorf("TestRuntimeBootstrapAfterExpiry: Bootstrap again: %s", msg)
	}
	if msg := rtOnlyReads(e.sent()[before:]); msg != "" {
		t.Errorf("TestRuntimeBootstrapAfterExpiry: Bootstrap again: %s", msg)
	}
	if got, _ := e.fb.object(rbCurrent); got.ETag != pointer.ETag {
		t.Errorf("TestRuntimeBootstrapAfterExpiry: the current pointer changed")
	}
}

// bcCommitted is the logical validation and commit time a Bootstrap at the manual clock's present records: the upper
// bound of the server time its fresh read of the authorization proves, the Date quantum past the true time's whole
// second. The bootstrap tests advance no clock during the operation.
func bcCommitted(e *rtEnv) time.Time {
	return e.fb.clock.Now().Truncate(time.Second).Add(time.Second)
}
