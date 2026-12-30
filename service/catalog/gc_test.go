package catalog_test

// Focused tests of the catalog-local deletion lifecycle (S/stageC-gc-opus): FenceDeletion, SealedDeletions and
// CompleteDeletion called on actual catalog processes of the rc environment. Every row stores a published chain
// genesis -> S1 (items, orders v1) -> S2 (items, orders v2) before any process opens. A process that observed S2 at
// the epoch and then waited past the one-hour history window certainly knows S1's window ended, so the orders v1
// objects S2 does not reference are collectible; a process that first observes S2 later still retains S1. The rc
// closure resolver answers from the test closure's own object map, so a row that loses an object drops it from both.

import (
	"cmp"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ggWait is past the rc environment's one-hour history window and orphan grace, with margin for the clock's
// calibrated uncertainty.
const ggWait = time.Hour + 10*time.Second

// ggEnv is an rc environment holding a published chain and an old orphan.
type ggEnv struct {
	*rcEnv
	graph genesisGraph
	// snaps and ids are the chain's snapshot objects and IDs: genesis, S1 and S2, the head.
	snaps []genesisObject
	ids   []string
	// v1Only is the orders v1 closure that S2 does not reference; head is the closure of S2.
	v1Only, head []model.ObjectRef
	// orphan is an unreferenced managed data file stored at the epoch.
	orphan model.ObjectRef
}

// ggOptions shapes a ggEnv.
type ggOptions struct {
	// epoch overrides the default initial time for tests sharing the process's wall-clock deadlines.
	epoch time.Time
	// registrations returns registrations stored in the registry, with their root manifests, before any process opens.
	registrations func(e *ggEnv) []*storage.Registration
}

func newGGEnv(t *testing.T, opts ggOptions) *ggEnv {
	t.Helper()
	e := &ggEnv{rcEnv: newRCEnv(t, rcOptions{epoch: opts.epoch})}
	now := e.fb.clock.Now().Truncate(time.Second)
	e.graph = e.genesis.initialized(t, now.Add(-3*time.Minute))
	for _, o := range append([]genesisObject{e.graph.Receipt, e.graph.Snapshot}, e.graph.Objects[6:]...) {
		e.fb.seed(o.Rel, o.Raw)
	}
	e.snaps, e.ids = []genesisObject{e.graph.Snapshot}, []string{e.graph.SnapshotID}
	var pointer genesisObject
	for i, orders := range []testBinding{e.tables.OrdersV1, e.tables.OrdersV2} {
		pointer = e.publish(now.Add(time.Duration(i-2)*time.Minute), ggTable(e, e.tables.Items), ggTable(e, orders))
	}
	e.fb.seed(pointer.Rel, pointer.Raw)
	lifetimes := e.graph.Lifetimes
	if opts.registrations != nil {
		record := &storage.LifetimesRecord{FormatVersion: 1, Revision: 1, Registrations: opts.registrations(e)}
		slices.SortFunc(record.Registrations, func(a, b *storage.Registration) int {
			return cmp.Or(strings.Compare(a.GetId(), b.GetId()), strings.Compare(a.GetIncarnation(), b.GetIncarnation()))
		})
		lifetimes = e.genesis.encode(t, "control/lifetimes.pb", record, true)
	}
	e.fb.seed(lifetimes.Rel, lifetimes.Raw)

	v1 := ggClosure(t, e, e.tables.OrdersV1.Metadata)
	v2 := ggClosure(t, e, e.tables.OrdersV2.Metadata)
	for _, ref := range v1 {
		if !slices.Contains(v2, ref) {
			e.v1Only = append(e.v1Only, ref)
		}
	}
	e.head = ggSorted(append(v2, ggClosure(t, e, e.tables.Items.Metadata)...))
	e.orphan = e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1"))
	return e
}

// publish stores a published child of the chain's last snapshot with tables, committed logically at committed, and
// returns the current pointer to it without storing the pointer.
func (e *ggEnv) publish(committed time.Time, tables ...*storage.CatalogTable) genesisObject {
	t := e.t
	t.Helper()
	parent := e.snaps[len(e.snaps)-1]
	sequence := uint64(len(e.snaps))
	id := uuid.New().String()
	tx, request, proposal := sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String())), sha([]byte(uuid.New().String()))
	generation := e.genesis.GenObject.ref()
	snapshot := e.genesis.encode(t, "catalog/snapshots/"+id+".pb", &storage.SnapshotRecord{
		FormatVersion: 1, Snapshot: &storage.SnapshotRecord_Published{Published: &storage.PublishedSnapshot{
			Body: &storage.SnapshotBody{
				SnapshotId: id, ParentSnapshotId: e.ids[len(e.ids)-1], ParentSnapshotLocation: parent.Location,
				ParentSnapshotSha256: parent.Sha256, Sequence: sequence, CommittedAt: timestamppb.New(committed),
				TransactionId: tx, AttemptId: 1, RequestDigest: request, ClusterGeneration: e.genesis.Gen.Generation,
				GenerationRecord: generation, Tables: tables,
			},
			ProposalDigest: proposal,
		}},
	}, false)
	e.fb.seed(snapshot.Rel, snapshot.Raw)
	e.snaps, e.ids = append(e.snaps, snapshot), append(e.ids, id)
	return e.genesis.encode(t, "catalog/current.pb", &storage.CurrentRecord{
		FormatVersion: 1, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: snapshot.Location, Sequence: sequence, TransactionId: tx, AttemptId: 1,
				RequestDigest: request, GenerationRecord: generation,
			},
			SnapshotSha256: snapshot.Sha256, ProposalDigest: proposal,
		}},
	}, true)
}

// headRef is the stored reference of S2.
func (e *ggEnv) headRef() *storage.SnapshotRef {
	o := e.snaps[2]
	return &storage.SnapshotRef{SnapshotId: e.ids[2], Location: o.Location, Sha256: o.Sha256, Sequence: 2}
}

// store stores fresh bytes at rel now and returns their reference.
func (e *ggEnv) store(rel string) model.ObjectRef {
	e.t.Helper()
	raw := []byte("gg object " + uuid.New().String() + "\n")
	e.fb.seed(rel, raw)
	return model.ObjectRef{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(raw), Size: int64(len(raw))}
}

// rel returns the name relative to the scope's prefix of a location in it.
func (e *ggEnv) rel(location string) string {
	e.t.Helper()
	rel, err := genesisRel(e.genesis.Scope, location)
	if err != nil {
		e.t.Fatalf("ggEnv.rel: %v", err)
	}
	return rel
}

// exists reports whether ref's location holds an object.
func (e *ggEnv) exists(ref model.ObjectRef) bool {
	e.t.Helper()
	_, ok := e.fb.object(e.rel(ref.Location))
	return ok
}

// writer returns a live writer registration of attempt 1 of transaction tx rooted at S2 that expires at expires and
// protects its exact orders table attempt directory and transaction attempt directory, and stores its root manifest.
func (e *ggEnv) writer(tx string, expires time.Time) *storage.Registration {
	e.t.Helper()
	prefixes := []string{
		e.fb.base + "tables/sales/orders/attempts/" + tx + "/1/",
		e.fb.base + "transactions/" + tx + "/attempts/1/",
	}
	roots := e.genesis.encode(e.t, "control/roots/<sha256>.pb", &storage.RootsRecord{
		FormatVersion: 1, Snapshots: []*storage.SnapshotRef{e.headRef()}, OutputPrefixes: prefixes,
	}, false)
	e.fb.seed(roots.Rel, roots.Raw)
	return &storage.Registration{
		Id: uuid.New().String(), Incarnation: uuid.New().String(), Kind: storage.RegistrationKind_REGISTRATION_KIND_WRITER,
		State: storage.RegistrationState_REGISTRATION_STATE_LIVE, RootSnapshot: e.headRef(), RootManifest: roots.ref(),
		OutputPrefixes: prefixes, ExpiresAt: timestamppb.New(expires), AbsoluteDeadline: timestamppb.New(expires),
		Attempt: &storage.RegistrationAttempt{
			TransactionId: tx, AttemptId: 1,
			Intent: &storage.Ref{
				Location: genesisLocation(e.genesis.Scope, "transactions/"+tx+"/attempts/1/intent.pb"),
				Sha256:   sha([]byte("intent " + tx)),
			},
		},
	}
}

// cursor returns the arguments of a cursor pinning sources of the chain's snapshot i.
func (e *ggEnv) cursor(i int, sources ...model.TableID) catalog.PinArgs {
	principal := newTestPrincipal()
	e.access.policy.allow(principal, "read")
	return catalog.PinArgs{
		Kind: catalog.PinCursor, Snapshot: modelID(e.t, model.ParseSnapshotID, e.ids[i]), Deadline: e.fb.clock.Now().Add(5 * time.Minute),
		Credential: e.access.credential(principal), Principal: principal,
		Sources: immutable.NewSlice(sources),
	}
}

// expire has p observe S2 at the epoch and then waits past the history window and orphan grace, so p knows S1's
// window ended.
func (e *ggEnv) expire(p rcProcess) {
	e.t.Helper()
	ggObserve(e.t, e, p)
	e.fb.clock.Advance(ggWait)
}

func ggObserve(t *testing.T, e *ggEnv, p rcProcess) {
	t.Helper()
	v, err := p.s.Current(t.Context())
	if err != nil || v.Snapshot.GetID().String() != e.ids[2] {
		t.Fatalf("Current: got %s, %v, want S2 %s", v.Snapshot.GetID(), err, e.ids[2])
	}
}

func ggTable(e *ggEnv, b testBinding) *storage.CatalogTable {
	m := e.genesis.Members.Members[0]
	return &storage.CatalogTable{
		Table: &pb.TableIdentifier{Namespace: b.Namespace, Name: b.Table}, TableUuid: b.TableID.String(),
		MetadataLocation: b.Metadata.Location, MetadataSha256: hex.EncodeToString(b.Metadata.Digest[:]),
		Owner: &pb.Owner{
			NodeId: m.GetNodeId(), ProcessIncarnation: m.GetProcessIncarnation(), ReplicaId: m.GetReplicaId(),
			Endpoint: m.GetEndpoint(), Generation: e.genesis.Gen.GetGeneration(), Epoch: 1,
		},
	}
}

func ggClosure(t *testing.T, e *ggEnv, root model.ObjectRef) []model.ObjectRef {
	t.Helper()
	refs, err := e.closure.objects.resolve(t.Context(), root)
	if err != nil {
		t.Fatalf("ggClosure(%s): %v", root.Location, err)
	}
	return refs
}

// ggDataRel returns a fresh data file name of attempt n of transaction tx of a sales table.
func ggDataRel(table, tx, n string) string {
	return "tables/sales/" + table + "/attempts/" + tx + "/" + n + "/data/" + uuid.New().String() + ".parquet"
}

func ggSorted(refs []model.ObjectRef) []model.ObjectRef {
	out := slices.Clone(refs)
	slices.SortFunc(out, func(a, b model.ObjectRef) int { return strings.Compare(a.Location, b.Location) })
	return slices.CompactFunc(out, func(a, b model.ObjectRef) bool { return a == b })
}

func ggJoin(sets ...[]model.ObjectRef) []model.ObjectRef {
	var out []model.ObjectRef
	for _, s := range sets {
		out = append(out, s...)
	}
	return out
}

// ggRegistry decodes the stored lifetime registry.
func ggRegistry(t *testing.T, e *ggEnv) *storage.LifetimesRecord {
	t.Helper()
	o, ok := e.fb.object("control/lifetimes.pb")
	record := &storage.LifetimesRecord{}
	if !ok {
		t.Fatal("ggRegistry: no lifetime registry")
	}
	if err := proto.Unmarshal(o.Data, record); err != nil {
		t.Fatalf("ggRegistry: %v", err)
	}
	return record
}

// ggDeletes returns every Delete request a client sent.
func ggDeletes(e *ggEnv) []fakeRequest {
	var out []fakeRequest
	for _, ev := range e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakeDelete }) {
		out = append(out, ev.Request)
	}
	return out
}

// ggSweep returns the registry's reference to the plan of sweep id, or nil.
func ggSweep(t *testing.T, e *ggEnv, id string) *storage.SweepReference {
	t.Helper()
	for _, ref := range ggRegistry(t, e).GetSweeps() {
		if ref.GetSweepId() == id {
			return ref
		}
	}
	return nil
}

// ggCheckSealed checks that fence is a confirmed sealed plan of exactly want whose candidates all still exist.
func ggCheckSealed(t *testing.T, e *ggEnv, fence catalog.DeletionFence, want []model.ObjectRef) string {
	t.Helper()
	if id, err := uuid.Parse(fence.ID); err != nil || id.String() != fence.ID {
		return fmt.Sprintf("fence ID %q is not a canonical UUID", fence.ID)
	}
	if got := fence.Objects.Copy(); !slices.Equal(got, ggSorted(want)) {
		return fmt.Sprintf("fence objects %v, want %v", got, ggSorted(want))
	}
	ref := ggSweep(t, e, fence.ID)
	plan := "maintenance/sweeps/" + fence.ID + ".pb"
	switch {
	case ref == nil:
		return "the registry holds no reference to the fence's plan"
	case ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED:
		return fmt.Sprintf("the plan's state is %v, want sealed", ref.GetState())
	case ref.GetPlanLocation() != genesisLocation(e.genesis.Scope, plan):
		return fmt.Sprintf("the plan is at %s, want %s", ref.GetPlanLocation(), plan)
	case ref.GetPlanSha256() != hex.EncodeToString(fence.Digest[:]):
		return fmt.Sprintf("the registry binds plan SHA-256 %s, but the fence's digest is %x", ref.GetPlanSha256(), fence.Digest)
	}
	if o, ok := e.fb.object(plan); !ok || o.Digest != fence.Digest {
		return "the stored plan does not have the fence's digest"
	}
	for _, ref := range want {
		if !e.exists(ref) {
			return fmt.Sprintf("candidate %s was deleted by sealing", ref.Location)
		}
	}
	return ""
}

// ggEtags returns the stored ETag of each ref.
func ggEtags(t *testing.T, e *ggEnv, refs []model.ObjectRef) map[string]string {
	t.Helper()
	out := map[string]string{}
	for _, ref := range refs {
		o, ok := e.fb.object(e.rel(ref.Location))
		if !ok {
			t.Fatalf("ggEtags: %s does not exist", ref.Location)
		}
		out[e.fb.base+e.rel(ref.Location)] = string(o.ETag)
	}
	return out
}

// ggCheckDeletes checks that every Delete sent is of a sealed candidate conditioned on the ETag it was sealed with.
func ggCheckDeletes(e *ggEnv, etags map[string]string) string {
	for _, r := range ggDeletes(e) {
		if want, ok := etags[r.Name]; !ok || string(r.IfMatch) != want {
			return fmt.Sprintf("Delete of %s with If-Match %q is not of a sealed candidate with its sealed ETag", r.Name, r.IfMatch)
		}
	}
	return ""
}

// ggForge rewrites each candidate of sealed plan id with mutate and rebinds the plan and the registry's reference to
// the forged records, as a writer with access to storage could, so only the checks of the plan's contents stand.
func ggForge(e *ggEnv, id string, mutate func(*storage.Candidate)) {
	e.t.Helper()
	ggRewriteCandidates(e, id, func(list *storage.CandidatesRecord) {
		for _, candidate := range list.GetCandidates() {
			mutate(candidate)
		}
	})
}

// ggRewriteCandidates changes a sealed plan's candidate manifest and rebinds its content references in fixture storage.
func ggRewriteCandidates(e *ggEnv, id string, mutate func(*storage.CandidatesRecord)) {
	t := e.t
	t.Helper()
	planRel := "maintenance/sweeps/" + id + ".pb"
	o, _ := e.fb.object(planRel)
	plan := &storage.SweepRecord{}
	if err := proto.Unmarshal(o.Data, plan); err != nil {
		t.Fatalf("ggForge: decoding plan %s: %v", id, err)
	}
	c, _ := e.fb.object(e.rel(plan.GetCandidatesManifest().GetLocation()))
	list := &storage.CandidatesRecord{}
	if err := proto.Unmarshal(c.Data, list); err != nil {
		t.Fatalf("ggForge: decoding the candidates of plan %s: %v", id, err)
	}
	mutate(list)
	// The fixture encoder refuses an ineligible candidate, so the forged manifest is marshaled as a writer would.
	raw, err := proto.MarshalOptions{Deterministic: true}.Marshal(list)
	if err != nil {
		t.Fatalf("ggForge: encoding the candidates of plan %s: %v", id, err)
	}
	digest := sha(raw)
	forgedRel := "maintenance/candidates/" + digest + ".pb"
	e.fb.seed(forgedRel, raw)
	plan.CandidatesManifest = &storage.Ref{Location: genesisLocation(e.genesis.Scope, forgedRel), Sha256: digest}
	rebound := e.genesis.encode(t, planRel, plan, false)
	e.fb.seed(rebound.Rel, rebound.Raw)
	registry := ggRegistry(t, e)
	for _, ref := range registry.GetSweeps() {
		if ref.GetSweepId() == id {
			ref.PlanSha256 = rebound.Sha256
		}
	}
	lifetimes := e.genesis.encode(t, "control/lifetimes.pb", registry, true)
	e.fb.seed(lifetimes.Rel, lifetimes.Raw)
}

// TestGCRecoveryRoots requires recovery to reject contradictions between the content-bound manifests even
// when the caller's handle matches the stored plan. No conditional delete may be attempted on refusal.
func TestGCRecoveryRoots(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		edit    func(*ggEnv, *storage.RootsRecord)
		wantErr bool
	}{
		{"Success: neighboring prefix", func(e *ggEnv, r *storage.RootsRecord) {
			r.OutputPrefixes = []string{e.fb.base + "tables/sales/orders_extra/"}
		}, false},
		{"Error: entire catalog prefix protects every candidate", func(e *ggEnv, r *storage.RootsRecord) {
			r.OutputPrefixes = []string{e.fb.base}
		}, true},
		{"Error: protected directory under a neighboring catalog prefix", func(e *ggEnv, r *storage.RootsRecord) {
			r.OutputPrefixes = []string{strings.TrimSuffix(e.fb.base, "/") + "_other/tables/sales/orders/"}
		}, true},
		{"Error: protected directory cannot contain an addressable Blob", func(e *ggEnv, r *storage.RootsRecord) {
			r.OutputPrefixes = []string{e.fb.base + "tables/sales./orders/"}
		}, true},
		{"Error: protected directory starts with a slash relative to the store", func(e *ggEnv, r *storage.RootsRecord) {
			r.OutputPrefixes = []string{e.fb.base + "/tables/sales/orders/"}
		}, true},
		{"Error: more roots than any pass can freeze", func(e *ggEnv, r *storage.RootsRecord) {
			for i := range 1024 {
				id := fmt.Sprintf("00000000-0000-4000-8000-%012x", i)
				r.Snapshots = append(r.Snapshots, &storage.SnapshotRef{SnapshotId: id, Sequence: uint64(i),
					Sha256: sha([]byte(id)), Location: genesisLocation(e.genesis.Scope, "catalog/snapshots/"+id+".pb")})
			}
			slices.SortFunc(r.Snapshots, func(a, b *storage.SnapshotRef) int { return strings.Compare(a.SnapshotId, b.SnapshotId) })
		}, true},
		{"Error: wrong digest for frozen snapshot", func(_ *ggEnv, r *storage.RootsRecord) {
			r.Snapshots[0].Sha256 = sha([]byte("other snapshot"))
		}, true},
		{"Error: historical snapshot names another snapshot's location", func(e *ggEnv, r *storage.RootsRecord) {
			r.Snapshots = append(r.Snapshots, &storage.SnapshotRef{
				SnapshotId: e.ids[1], Sequence: 1, Sha256: e.snaps[1].Sha256, Location: e.snaps[2].Location,
			})
			slices.SortFunc(r.Snapshots, func(a, b *storage.SnapshotRef) int { return strings.Compare(a.SnapshotId, b.SnapshotId) })
		}, true},
		{"Error: candidate named by a protected object", func(e *ggEnv, r *storage.RootsRecord) {
			o := e.orphan
			r.Objects = []*storage.Object{{Location: o.Location, Sha256: hex.EncodeToString(o.Digest[:]),
				ByteLength: uint64(o.Size), Role: storage.ObjectRole_OBJECT_ROLE_DATA}}
		}, true},
		{"Error: candidate under a protected output prefix", func(e *ggEnv, r *storage.RootsRecord) {
			r.OutputPrefixes = []string{e.fb.base + "tables/sales/orders/"}
		}, true},
	} {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		f, err := p.s.FenceDeletion(ctx, immutable.NewSlice([]model.ObjectRef{e.orphan}))
		if err != nil {
			t.Fatal(test.name, err)
		}
		rel := "maintenance/sweeps/" + f.ID + ".pb"
		o, _ := e.fb.object(rel)
		plan := &storage.SweepRecord{}
		if err := proto.Unmarshal(o.Data, plan); err != nil {
			t.Fatal(test.name, err)
		}
		r := &storage.RootsRecord{FormatVersion: 1, Snapshots: []*storage.SnapshotRef{proto.CloneOf(plan.FreezeSnapshot)}}
		test.edit(e, r)
		root := e.genesis.encode(t, "control/roots/<sha256>.pb", r, false)
		e.fb.seed(root.Rel, root.Raw)
		plan.RootsManifest = root.ref()
		rebound := e.genesis.encode(t, rel, plan, false)
		e.fb.seed(rel, rebound.Raw)
		f.Digest = sha256.Sum256(rebound.Raw)
		record := ggRegistry(t, e)
		record.Sweeps[0].PlanSha256 = rebound.Sha256
		reg := e.genesis.encode(t, "control/lifetimes.pb", record, true)
		e.fb.seed(reg.Rel, reg.Raw)
		q := e.open()
		list, listErr := q.s.SealedDeletions(ctx)
		err = q.s.CompleteDeletion(ctx, f)
		if test.wantErr {
			if list.Len() != 0 || errors.Details(listErr).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA ||
				errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA || !e.exists(e.orphan) ||
				ggSentBy(e, q.client, fakeDelete) != 0 {
				t.Errorf("%s: listed %d, list error %v, completion %v, retained %t", test.name, list.Len(), listErr, err, e.exists(e.orphan))
			}
		} else if listErr != nil || list.Len() != 1 || err != nil || e.exists(e.orphan) {
			t.Errorf("%s: listed %d, list error %v, completion %v", test.name, list.Len(), listErr, err)
		}
	}
}

// TestGCRecoverySealLimit checks that an impossible pending inventory cannot authorize even a genuine individual seal.
func TestGCRecoverySealLimit(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e, p, refs := ggOrphans(t, 1)
	f, err := p.s.FenceDeletion(ctx, immutable.NewSlice(refs))
	if err != nil {
		t.Fatal(err)
	}
	r := ggRegistry(t, e)
	for i := range 64 {
		ref := proto.CloneOf(r.Sweeps[0])
		ref.SweepId = fmt.Sprintf("00000000-0000-4000-8001-%012x", i)
		ref.PlanLocation = genesisLocation(e.genesis.Scope, "maintenance/sweeps/"+ref.SweepId+".pb")
		r.Sweeps = append(r.Sweeps, ref)
	}
	slices.SortFunc(r.Sweeps, func(a, b *storage.SweepReference) int { return strings.Compare(a.SweepId, b.SweepId) })
	reg := e.genesis.encode(t, "control/lifetimes.pb", r, true)
	e.fb.seed(reg.Rel, reg.Raw)
	q := e.open()
	list, listErr := q.s.SealedDeletions(ctx)
	err = q.s.CompleteDeletion(ctx, f)
	if list.Len() != 0 || fakeTypeOf(listErr) != errors.TypeCorruptMetadata || fakeTypeOf(err) != errors.TypeCorruptMetadata ||
		!e.exists(refs[0]) || ggSentBy(e, q.client, fakeDelete) != 0 {
		t.Fatal("oversized seal inventory allowed recovery", list.Len(), listErr, err)
	}
}

// TestGCRecoveryRevision checks that the seal advanced the observed registry and that a still-pending plan
// has a possible completion revision before deleting anything. A completed plan needs no further increment.
func TestGCRecoveryRevision(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name     string
		revision func(uint64) uint64
		complete bool
		want     errors.Type
	}{
		{"Error: registry does not include seal increment", func(r uint64) uint64 { return r - 1 }, false, errors.TypeCorruptMetadata},
		{"Error: sealed without any remaining completion revision", func(uint64) uint64 { return math.MaxUint64 }, false, errors.TypeUnsupportedOperation},
		{"Success: last increment can complete the plan", func(uint64) uint64 { return math.MaxUint64 - 1 }, false, errors.TypeUnknown},
		{"Success: completed plan needs no remaining revision", func(uint64) uint64 { return math.MaxUint64 }, true, errors.TypeUnknown},
	} {
		ctx := t.Context()
		e, p, refs := ggOrphans(t, 1)
		f, err := p.s.FenceDeletion(ctx, immutable.NewSlice(refs))
		if err != nil {
			t.Fatal(test.name, err)
		}
		if test.complete {
			if err := p.s.CompleteDeletion(ctx, f); err != nil {
				t.Fatal(test.name, err)
			}
		}
		r := ggRegistry(t, e)
		r.Revision = test.revision(r.Revision)
		reg := e.genesis.encode(t, "control/lifetimes.pb", r, true)
		e.fb.seed(reg.Rel, reg.Raw)
		q := e.open()
		err = q.s.CompleteDeletion(ctx, f)
		if msg := rcCheckErr(err, test.want != errors.TypeUnknown, test.want, rcPermanent); msg != "" {
			t.Error(test.name, msg)
		}
		if test.want != errors.TypeUnknown && (!e.exists(refs[0]) || ggSentBy(e, q.client, fakeDelete) != 0) {
			t.Error(test.name, "invalid recovery dispatched a delete")
		}
		if test.want == errors.TypeUnknown && (e.exists(refs[0]) || ggRegistry(t, e).Revision != math.MaxUint64) {
			t.Error(test.name, "completion did not preserve the terminal revision")
		}
	}
}

// TestGCRecoveryShortfall permits real cleanup in an older underfunded registry but no physical deletion once its
// last increment has been consumed. Replaying the completed plan must not erase the remaining candidate.
func TestGCRecoveryShortfall(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e, p, refs := ggOrphans(t, 2)
	var seals [2]catalog.DeletionFence
	for i := range seals {
		f, err := p.s.FenceDeletion(ctx, immutable.NewSlice(refs[i:i+1]))
		if err != nil {
			t.Fatal(err)
		}
		seals[i] = f
	}
	r := ggRegistry(t, e)
	r.Revision = math.MaxUint64 - 1
	reg := e.genesis.encode(t, "control/lifetimes.pb", r, true)
	e.fb.seed(reg.Rel, reg.Raw)
	q := e.open()
	if err := q.s.CompleteDeletion(ctx, seals[0]); err != nil || e.exists(refs[0]) || !e.exists(refs[1]) {
		t.Fatal("last increment did not complete just the selected plan", err)
	}
	cold := e.open()
	pending, err := cold.s.SealedDeletions(ctx)
	if err != nil || pending.Len() != 1 || pending.Get(0).ID != seals[1].ID || ggRegistry(t, e).Revision != math.MaxUint64 {
		t.Fatal("cold store did not recover exactly the outstanding seal at exhaustion", err)
	}
	if err := cold.s.CompleteDeletion(ctx, seals[0]); err != nil {
		t.Fatal("completed plan required another revision", err)
	}
	err = cold.s.CompleteDeletion(ctx, seals[1])
	if rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent) != "" ||
		!e.exists(refs[1]) || ggSentBy(e, cold.client, fakeDelete) != 0 {
		t.Fatal("exhausted registry dispatched deletion or lost the outstanding target", err)
	}
}

// TestGCSealRevision refuses an admission that would use the revision needed to complete another pending sweep.
func TestGCSealRevision(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		room    uint64
		wantErr bool
	}{
		{"Success: seal and two completions fit", 3, false},
		{"Error: seal would strand one of two completions", 2, true},
	} {
		ctx := t.Context()
		e, p, refs := ggOrphans(t, 2)
		first, err := p.s.FenceDeletion(ctx, immutable.NewSlice(refs[:1]))
		if err != nil {
			t.Fatal(test.name, err)
		}
		r := ggRegistry(t, e)
		r.Revision = math.MaxUint64 - test.room
		reg := e.genesis.encode(t, "control/lifetimes.pb", r, true)
		e.fb.seed(reg.Rel, reg.Raw)
		before := ggSentBy(e, p.client, fakePut)
		second, err := p.s.FenceDeletion(ctx, immutable.NewSlice(refs[1:]))
		if test.wantErr {
			if rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent) != "" || second.ID != "" ||
				before != ggSentBy(e, p.client, fakePut) || !proto.Equal(ggRegistry(t, e), r) {
				t.Error(test.name, "seal or record write despite insufficient revision budget", err)
			}
			continue
		}
		if err != nil {
			t.Fatal(test.name, err)
		}
		for _, f := range []catalog.DeletionFence{second, first} {
			if err := p.s.CompleteDeletion(ctx, f); err != nil {
				t.Fatal(test.name, err)
			}
		}
		if ggRegistry(t, e).Revision != math.MaxUint64 || e.exists(refs[0]) || e.exists(refs[1]) {
			t.Error(test.name, "both completions must fit")
		}
	}
}

// TestGCFenceDeletion checks the Store's nomination, protection and sealing decisions against fixture Blob storage.
func TestGCFenceDeletion(t *testing.T) {
	t.Parallel()

	young := func(e *ggEnv) model.ObjectRef {
		return e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1"))
	}
	tests := []struct {
		name string
		opts func(tx string) ggOptions
		// fresh runs the fence on a process that first observes S2 after the wait.
		fresh bool
		// candidates runs after the wait and returns the fence's argument and the objects it must seal.
		candidates func(e *ggEnv, tx string) (args, want []model.ObjectRef)
		wantErr    bool
		wantType   errors.Type
		perm       rcPermanence
	}{
		{
			name: "Success: seals the expired snapshot's exclusive closure and an old orphan, never the head's closure",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				want := ggJoin(e.v1Only, []model.ObjectRef{e.orphan})
				args := ggJoin(e.head, []model.ObjectRef{young(e)}, want)
				slices.Reverse(args)
				return args, want
			},
		},
		{
			name: "Success: a live writer's exact output prefix protects only its own attempt",
			opts: func(tx string) ggOptions {
				return ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
					return []*storage.Registration{e.writer(tx, e.fb.clock.Now().Add(3*time.Hour))}
				}}
			},
			candidates: func(e *ggEnv, tx string) ([]model.ObjectRef, []model.ObjectRef) {
				// Stored before the wait would be simpler, but a table object may be stored at any time; these
				// are backdated by being stored now and fenced after a second wait.
				own := e.store(ggDataRel("orders", tx, "1"))
				tenth := e.store(ggDataRel("orders", tx, "10"))
				other := e.store(ggDataRel("orders", sha([]byte(uuid.New().String())), "1"))
				items := e.store(ggDataRel("items", tx, "1"))
				e.fb.clock.Advance(ggWait)
				return []model.ObjectRef{own, tenth, other, items}, []model.ObjectRef{tenth, other, items}
			},
		},
		{
			name: "Success: two writers sharing a root retain their separate output prefixes",
			opts: func(tx string) ggOptions {
				return ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
					expiry := e.fb.clock.Now().Add(3 * time.Hour)
					a, b := e.writer(tx, expiry), e.writer(sha([]byte(tx)), expiry)
					root := e.genesis.encode(t, "control/roots/<sha256>.pb", &storage.RootsRecord{
						FormatVersion: 1, Snapshots: []*storage.SnapshotRef{e.headRef()},
					}, false)
					e.fb.seed(root.Rel, root.Raw)
					a.RootManifest, b.RootManifest = root.ref(), root.ref()
					return []*storage.Registration{a, b}
				}}
			},
			candidates: func(e *ggEnv, tx string) ([]model.ObjectRef, []model.ObjectRef) {
				a := e.store(ggDataRel("orders", tx, "1"))
				b := e.store(ggDataRel("orders", sha([]byte(tx)), "1"))
				e.fb.clock.Advance(ggWait)
				return []model.ObjectRef{a, b, e.orphan}, []model.ObjectRef{e.orphan}
			},
		},
		{
			name: "Error: live writer has a protected directory outside this catalog",
			opts: func(tx string) ggOptions {
				return ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
					writer := e.writer(tx, e.fb.clock.Now().Add(3*time.Hour))
					writer.OutputPrefixes = []string{"other-catalog/tables/sales/orders/"}
					return []*storage.Registration{writer}
				}}
			},
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return []model.ObjectRef{e.orphan}, nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Success: a live cursor of the expired snapshot protects its closure",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				q := e.open()
				if _, err := q.s.Pin(e.t.Context(), e.cursor(1, e.tables.OrdersV1.TableID)); err != nil {
					e.t.Fatalf("Pin of S1 by a process that retains it: %v", err)
				}
				return ggJoin(e.v1Only, []model.ObjectRef{e.orphan}), []model.ObjectRef{e.orphan}
			},
		},
		{
			name: "Success: an expired writer whose resolution is unavailable keeps its outputs",
			opts: func(tx string) ggOptions {
				return ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
					return []*storage.Registration{e.writer(tx, e.fb.clock.Now().Add(10*time.Minute))}
				}}
			},
			candidates: func(e *ggEnv, tx string) ([]model.ObjectRef, []model.ObjectRef) {
				own := e.store(ggDataRel("orders", tx, "1"))
				e.fb.clock.Advance(ggWait)
				e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, "transactions/"+tx+"/identity.pb"), Unsent: fakeNoConnection})
				return []model.ObjectRef{own, e.orphan}, []model.ObjectRef{e.orphan}
			},
		},
		{
			name:  "Error: a process that has not seen the snapshot's window end retains it",
			fresh: true,
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return e.v1Only, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: the head's closure is never eligible",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return e.head, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: an orphan younger than the grace",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return []model.ObjectRef{young(e)}, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: an orphan older than the date quantum and the server clock's error but younger than the grace",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				o := young(e)
				e.fb.clock.Advance(5 * time.Minute)
				return []model.ObjectRef{o}, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: a candidate whose stored digest differs from the claim",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				ref := e.orphan
				ref.Digest[0] ^= 1
				return []model.ObjectRef{ref}, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: a candidate whose stored size differs from the claim",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				ref := e.orphan
				ref.Size++
				return []model.ObjectRef{ref}, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: a candidate that is not stored",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				rel := ggDataRel("orders", sha([]byte(uuid.New().String())), "1")
				return []model.ObjectRef{{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(nil)}}, nil
			},
			wantErr: true, wantType: errors.TypePreconditionFailed, perm: rcRetryable,
		},
		{
			name: "Error: an empty candidate list",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return nil, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a repeated candidate",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return []model.ObjectRef{e.orphan, e.orphan}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a negative size",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				ref := e.orphan
				ref.Size = -1
				return []model.ObjectRef{ref}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a control record is never a candidate",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				o, _ := e.fb.object("control/lifetimes.pb")
				return []model.ObjectRef{{Location: e.graph.Lifetimes.Location, Digest: o.Digest, Size: int64(len(o.Data))}}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a catalog snapshot is never a candidate",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				o := e.snaps[1]
				return []model.ObjectRef{{Location: o.Location, Digest: sha256.Sum256(o.Raw), Size: int64(len(o.Raw))}}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a transaction record is never a candidate",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				rel := "transactions/" + sha([]byte(uuid.New().String())) + "/attempts/1/proposal.pb"
				return []model.ObjectRef{{Location: genesisLocation(e.genesis.Scope, rel), Digest: sha256.Sum256(nil)}}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a table object outside an attempt's managed directories",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				return []model.ObjectRef{e.store("tables/sales/orders/attempts/" + sha([]byte(uuid.New().String())) + "/1/data/notes.txt")}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a location outside the catalog's scope",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				ref := e.orphan
				ref.Location = strings.Replace(ref.Location, "/iceflow/", "/elsewhere/", 1)
				return []model.ObjectRef{ref}, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: more candidates than one plan holds",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				tx := sha([]byte(uuid.New().String()))
				refs := make([]model.ObjectRef, 4097)
				for i := range refs {
					refs[i] = model.ObjectRef{Location: genesisLocation(e.genesis.Scope, ggDataRel("orders", tx, "1")), Size: 1}
				}
				return refs, nil
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a closure resolver failure seals nothing",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				e.closure.setFail(errors.E(e.t.Context(), errors.CatResource, errors.TypeTemporaryUnavailable, errors.New("gg: resolver down")))
				return ggJoin(e.v1Only, []model.ObjectRef{e.orphan}), nil
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable,
		},
		{
			name: "Error: a lost object of the head's closure aborts the pass",
			candidates: func(e *ggEnv, _ string) ([]model.ObjectRef, []model.ObjectRef) {
				lost := e.head[0]
				e.fb.remove(e.rel(lost.Location))
				e.closure.objects.drop(lost.Location)
				return []model.ObjectRef{e.orphan}, nil
			},
			wantErr: true, wantType: errors.TypeObjectUnavailable, perm: rcAnyPermanence,
		},
		{
			name: "Error: an expired writer whose attempt cannot be resolved is never guessed aborted",
			opts: func(tx string) ggOptions {
				return ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
					return []*storage.Registration{e.writer(tx, e.fb.clock.Now().Add(10*time.Minute))}
				}}
			},
			candidates: func(e *ggEnv, tx string) ([]model.ObjectRef, []model.ObjectRef) {
				return []model.ObjectRef{e.orphan}, nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		tx := sha([]byte(uuid.New().String()))
		var opts ggOptions
		if test.opts != nil {
			opts = test.opts(tx)
		}
		e := newGGEnv(t, opts)
		p := e.open()
		e.expire(p)
		if test.fresh {
			p = e.open()
		}
		args, want := test.candidates(e, tx)
		before := ggRegistry(t, e)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(args))
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCFenceDeletion(%s): %s", test.name, msg)
			continue
		}
		if lines := rcBodies(e.rcEnv); len(lines) != 0 {
			t.Errorf("TestGCFenceDeletion(%s): %v", test.name, lines)
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCFenceDeletion(%s): sealing sent %d deletes", test.name, n)
		}
		if err != nil {
			if after := ggRegistry(t, e); len(after.GetSweeps()) != 0 || !proto.Equal(after, before) {
				t.Errorf("TestGCFenceDeletion(%s): a failed fence changed the registry from %v to %v", test.name, before, after)
			}
			continue
		}
		if msg := ggCheckSealed(t, e, fence, want); msg != "" {
			t.Errorf("TestGCFenceDeletion(%s): %s", test.name, msg)
		}
		if n := len(ggRegistry(t, e).GetSweeps()); n != 1 {
			t.Errorf("TestGCFenceDeletion(%s): the registry holds %d plans, want 1", test.name, n)
		}
	}
}

// TestGCFenceRegistrationRoot freezes two live result registrations that bind one root manifest and the head's
// location and digest. The first registration frozen verifies its roots; the second must still be refused when its
// root names another snapshot ID or sequence than the stored snapshot, so no plan is sealed for an old orphan.
func TestGCFenceRegistrationRoot(t *testing.T) {
	t.Parallel()

	// first and second are the registration IDs, in the registry's order.
	const first, second = "00000000-0000-4000-8000-000000000001", "00000000-0000-4000-8000-000000000002"
	sequence := func(ref *storage.SnapshotRef) { ref.Sequence = 1 }
	id := func(ref *storage.SnapshotRef) { ref.SnapshotId = uuid.New().String() }
	tests := []struct {
		name string
		// edit rewrites the root snapshot of registration at.
		edit     func(ref *storage.SnapshotRef)
		at       string
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: two registrations with one valid root seal an old orphan"},
		{
			name: "Error: a root with another sequence frozen first is corruption that seals nothing",
			edit: sequence, at: first, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a root with another sequence frozen after a valid one is corruption that seals nothing",
			edit: sequence, at: second, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a root with another snapshot ID frozen first is corruption that seals nothing",
			edit: id, at: first, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name: "Error: a root with another snapshot ID frozen after a valid one is corruption that seals nothing",
			edit: id, at: second, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{registrations: func(e *ggEnv) []*storage.Registration {
			roots := e.genesis.encode(t, "control/roots/<sha256>.pb", &storage.RootsRecord{
				FormatVersion: 1, Snapshots: []*storage.SnapshotRef{e.headRef()},
			}, false)
			e.fb.seed(roots.Rel, roots.Raw)
			expires := timestamppb.New(e.fb.clock.Now().Add(3 * time.Hour))
			var out []*storage.Registration
			for _, at := range []string{first, second} {
				g := &storage.Registration{
					Id: at, Incarnation: uuid.New().String(), Kind: storage.RegistrationKind_REGISTRATION_KIND_RESULT,
					State: storage.RegistrationState_REGISTRATION_STATE_LIVE, RootSnapshot: e.headRef(), RootManifest: roots.ref(),
					ExpiresAt: expires, AbsoluteDeadline: expires,
					Attempt: &storage.RegistrationAttempt{TransactionId: sha([]byte(uuid.New().String())), AttemptId: 1},
				}
				if at == test.at {
					test.edit(g.RootSnapshot)
				}
				out = append(out, g)
			}
			return out
		}})
		p := e.open()
		e.expire(p)
		before := ggRegistry(t, e)

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan}))
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCFenceRegistrationRoot(%s): %s", test.name, msg)
			continue
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCFenceRegistrationRoot(%s): sealing sent %d deletes", test.name, n)
		}
		if err != nil {
			if after := ggRegistry(t, e); len(after.GetSweeps()) != 0 || !proto.Equal(after, before) {
				t.Errorf("TestGCFenceRegistrationRoot(%s): a refused fence changed the registry from %v to %v", test.name, before, after)
			}
			if !e.exists(e.orphan) {
				t.Errorf("TestGCFenceRegistrationRoot(%s): a refused fence deleted the orphan", test.name)
			}
			continue
		}
		if msg := ggCheckSealed(t, e, fence, []model.ObjectRef{e.orphan}); msg != "" {
			t.Errorf("TestGCFenceRegistrationRoot(%s): %s", test.name, msg)
		}
	}
}

// TestGCFenceTombstoneSweep checks that a mismatched sweep ID or unusable candidate manifest stops a later fence.
// An intact indexed plan is not read again and lets the orphan seal.
func TestGCFenceTombstoneSweep(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// indexed has the process index the sealed plan before the reference is rewritten.
		indexed bool
		// rewrite renames the plan's sweep in the registry's reference.
		rewrite  bool
		empty    bool
		forge    func(*storage.Candidate)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: an intact indexed plan is not read again and an old orphan seals", indexed: true},
		{name: "Error: an empty candidate manifest cannot supply tombstones", empty: true, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent},
		{name: "Error: weak ETag cannot supply tombstones", forge: func(c *storage.Candidate) { c.Etag = `W/"1"` },
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent},
		{
			name:    "Error: an indexed plan whose reference names another sweep is corruption that seals nothing",
			indexed: true, rewrite: true, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
		{
			name:    "Error: an unindexed plan whose reference names another sweep is corruption that seals nothing",
			rewrite: true, wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		first, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(e.v1Only))
		if err != nil {
			t.Errorf("TestGCFenceTombstoneSweep(%s): first FenceDeletion: %v", test.name, err)
			continue
		}
		if test.indexed {
			// Every candidate is already sealed, so this pass only indexes the plan and seals nothing.
			_, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(e.v1Only))
			if msg := rcCheckErr(err, true, errors.TypePreconditionFailed, rcAnyPermanence); msg != "" {
				t.Errorf("TestGCFenceTombstoneSweep(%s): indexing FenceDeletion: %s", test.name, msg)
				continue
			}
		}
		if test.rewrite {
			registry := ggRegistry(t, e)
			for _, ref := range registry.GetSweeps() {
				if ref.GetSweepId() == first.ID {
					ref.SweepId = uuid.New().String()
				}
			}
			registry.Revision++
			o := e.genesis.encode(t, "control/lifetimes.pb", registry, true)
			e.fb.seed(o.Rel, o.Raw)
		}
		if test.empty {
			ggRewriteCandidates(e, first.ID, func(list *storage.CandidatesRecord) { list.Candidates = nil })
		}
		if test.forge != nil {
			ggForge(e, first.ID, test.forge)
		}
		before := ggRegistry(t, e)
		mark := len(e.fb.events())

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan}))
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCFenceTombstoneSweep(%s): %s", test.name, msg)
			continue
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCFenceTombstoneSweep(%s): sealing sent %d deletes", test.name, n)
		}
		if err != nil {
			if after := ggRegistry(t, e); !proto.Equal(after, before) {
				t.Errorf("TestGCFenceTombstoneSweep(%s): a refused fence changed the registry from %v to %v", test.name, before, after)
			}
			if !e.exists(e.orphan) {
				t.Errorf("TestGCFenceTombstoneSweep(%s): a refused fence deleted the orphan", test.name)
			}
			continue
		}
		if msg := ggCheckSealed(t, e, fence, []model.ObjectRef{e.orphan}); msg != "" {
			t.Errorf("TestGCFenceTombstoneSweep(%s): %s", test.name, msg)
		}
		plan := e.fb.base + "maintenance/sweeps/" + first.ID + ".pb"
		if n := ocSince(e.rcEnv, mark).count(fakeGet, func(r fakeRequest) bool { return r.Name == plan }); n != 0 {
			t.Errorf("TestGCFenceTombstoneSweep(%s): the indexed plan was read %d times again", test.name, n)
		}
	}
}

// TestGCFenceAmbiguousSeal loses the answer of the registry CAS that seals the plan, and the read that could resolve
// it. The fence fails without deleting anything and keeps the pointer lease while the write may still apply; a
// restarted process finds the plan sealed only if the write applied, and only then may complete it.
func TestGCFenceAmbiguousSeal(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		reply     fakeReply
		wantFound bool
	}{
		{name: "Success: a lost seal that applied is found and completed after restart", reply: fakeLost, wantFound: true},
		{name: "Success: a lost seal that never applied authorizes nothing", reply: fakeDropped},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		want := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{e.orphan}))
		etags := ggEtags(t, e, want)
		// Match runs under the backend's lock, so sent is only touched there: the readback fault matches the
		// first Get of the registry after the lost CAS.
		sent := false
		put, get := e.fb.on(fakePut, "control/lifetimes.pb"), e.fb.on(fakeGet, "control/lifetimes.pb")
		e.fb.arm(fakeFault{Match: func(r fakeRequest) bool {
			sent = sent || put(r)
			return put(r)
		}, Reply: test.reply})
		e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return sent && get(r) }, Unsent: fakeNoConnection})

		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if msg := rcCheckErr(err, true, errors.TypeIndeterminateCommit, rcAnyPermanence); msg != "" {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): %s", test.name, msg)
			continue
		}
		if fence.ID != "" || fence.Objects.Len() != 0 {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): an ambiguous seal returned fence %+v", test.name, fence)
		}
		if o, ok := e.fb.object("catalog/current.pb"); !ok || !o.Leased {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): the pointer lease was released while the seal may still apply", test.name)
		}
		if o, ok := e.fb.object("maintenance/gc-lease"); !ok || !o.Leased {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): the worker lease was released while the seal may still apply", test.name)
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): an ambiguous seal sent %d deletes", test.name, n)
		}

		e.fb.clock.Advance(2 * time.Minute)
		q := e.open()
		list, err := q.s.SealedDeletions(t.Context())
		if err != nil {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): SealedDeletions: %v", test.name, err)
			continue
		}
		if got := list.Len() == 1; got != test.wantFound || list.Len() > 1 {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): a restarted process lists %d plans, want found=%v", test.name, list.Len(), test.wantFound)
			continue
		}
		if !test.wantFound {
			for _, ref := range want {
				if !e.exists(ref) {
					t.Errorf("TestGCFenceAmbiguousSeal(%s): %s was deleted without a sealed plan", test.name, ref.Location)
				}
			}
			continue
		}
		found := list.Get(0)
		if msg := ggCheckSealed(t, e, found, want); msg != "" {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): %s", test.name, msg)
			continue
		}
		if err := q.s.CompleteDeletion(t.Context(), found); err != nil {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): CompleteDeletion: %v", test.name, err)
			continue
		}
		for _, ref := range want {
			if e.exists(ref) {
				t.Errorf("TestGCFenceAmbiguousSeal(%s): %s survived its completed plan", test.name, ref.Location)
			}
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCFenceAmbiguousSeal(%s): %s", test.name, msg)
		}
	}
}

// TestGCFencePointerMoved moves the current pointer while a pass acquires the lifetime gate. A pass whose pointer moved
// seals nothing and is repeated on the new head, whose closure holds orders v1 again; a pointer that moves before every
// pass leaves the fence unavailable.
func TestGCFencePointerMoved(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		changes int
		wantErr bool
	}{
		{name: "Success: a pass whose pointer moved is repeated on the new head", changes: 1},
		{name: "Error: a pointer that moves before every pass seals nothing", changes: 3, wantErr: true},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		next := e.publish(e.fb.clock.Now().Truncate(time.Second), ggTable(e, e.tables.Items), ggTable(e, e.tables.OrdersV1))
		gate := e.fb.on(fakeAcquire, "control/lifetimes.pb")
		var held []*fakeArmed
		for range test.changes {
			held = append(held, e.fb.arm(fakeFault{Match: func(r fakeRequest) bool { return r.Client == p.client && gate(r) }, Hold: true}))
		}
		before := ggRegistry(t, e)
		ctx := t.Context()

		var fence catalog.DeletionFence
		var err error
		g := context.Pool(ctx).Group()
		g.Go(ctx, func(ctx context.Context) error {
			fence, err = p.s.FenceDeletion(ctx, immutable.NewSlice(ggJoin(e.v1Only, []model.ObjectRef{e.orphan})))
			return nil
		})
		for i, h := range held {
			h.InFlight()
			if i == 0 {
				e.fb.seed(next.Rel, next.Raw)
			} else {
				o, _ := e.fb.object(next.Rel)
				e.fb.seed(next.Rel, o.Data)
			}
			h.Apply()
			h.Respond(fakeAnswered)
		}
		if werr := g.Wait(ctx); werr != nil {
			t.Fatalf("TestGCFencePointerMoved(%s): %v", test.name, werr)
		}

		if msg := rcCheckErr(err, test.wantErr, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
			t.Errorf("TestGCFencePointerMoved(%s): %s", test.name, msg)
			continue
		}
		if n := len(ggDeletes(e)); n != 0 {
			t.Errorf("TestGCFencePointerMoved(%s): sealing sent %d deletes", test.name, n)
		}
		if err != nil {
			if after := ggRegistry(t, e); !proto.Equal(after, before) {
				t.Errorf("TestGCFencePointerMoved(%s): a failed fence changed the registry from %v to %v", test.name, before, after)
			}
			continue
		}
		if msg := ggCheckSealed(t, e, fence, []model.ObjectRef{e.orphan}); msg != "" {
			t.Errorf("TestGCFencePointerMoved(%s): %s", test.name, msg)
		}
	}
}

// TestGCCompleteDeletionLeaseSpent spends the worker lease while the first delete is in flight. Completion dispatches
// no delete beyond the lease and leaves the plan sealed for a restarted process to finish.
func TestGCCompleteDeletionLeaseSpent(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	e.expire(p)
	want := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{e.orphan}))
	fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
	if err != nil {
		t.Fatalf("TestGCCompleteDeletionLeaseSpent: FenceDeletion: %v", err)
	}
	etags := ggEtags(t, e, want)
	h := e.fb.arm(fakeFault{Match: e.fb.on(fakeDelete, e.rel(want[0].Location)), Hold: true})
	ctx := t.Context()

	g := context.Pool(ctx).Group()
	g.Go(ctx, func(ctx context.Context) error {
		err = p.s.CompleteDeletion(ctx, fence)
		return nil
	})
	h.InFlight()
	e.fb.clock.Advance(time.Minute + time.Second)
	h.Apply()
	h.Respond(fakeAnswered)
	if werr := g.Wait(ctx); werr != nil {
		t.Fatalf("TestGCCompleteDeletionLeaseSpent: %v", werr)
	}

	if msg := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); msg != "" {
		t.Errorf("TestGCCompleteDeletionLeaseSpent: %s", msg)
	}
	if n := len(ggDeletes(e)); n != 1 {
		t.Errorf("TestGCCompleteDeletionLeaseSpent: sent %d deletes, want only the one dispatched under the lease", n)
	}
	if ref := ggSweep(t, e, fence.ID); ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED {
		t.Errorf("TestGCCompleteDeletionLeaseSpent: the plan is %v, want sealed", ref.GetState())
	}
	q := e.open()
	list, err := q.s.SealedDeletions(t.Context())
	if err != nil || list.Len() != 1 {
		t.Fatalf("TestGCCompleteDeletionLeaseSpent: a restarted process lists %d plans, %v; want the one sealed", list.Len(), err)
	}
	if err := q.s.CompleteDeletion(t.Context(), list.Get(0)); err != nil {
		t.Errorf("TestGCCompleteDeletionLeaseSpent: resumed CompleteDeletion: %v", err)
	}
	for _, o := range want {
		if e.exists(o) {
			t.Errorf("TestGCCompleteDeletionLeaseSpent: %s survived its completed plan", o.Location)
		}
	}
	if msg := ggCheckDeletes(e, etags); msg != "" {
		t.Errorf("TestGCCompleteDeletionLeaseSpent: %s", msg)
	}
}

// TestGCCompleteDeletion checks sealed-version deletes, their durable progress and resumable refusals.
func TestGCCompleteDeletion(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// prepare changes storage or the handle after the seal and before CompleteDeletion.
		prepare  func(e *ggEnv, fence *catalog.DeletionFence)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
		// gone are the indexes of the fence's objects a failed call must have deleted; the rest must remain.
		gone []int
		// resume has a restarted process list the plan, which is still sealed, and complete it.
		resume bool
		// leased puts a foreign lease on the second candidate until after the first completion call.
		leased bool
		noIO   bool
	}{
		{name: "Success: deletes every candidate with its sealed ETag and records completion"},
		{
			name: "Success: a candidate already gone is complete",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				e.fb.remove(e.rel(fence.Objects.Get(0).Location))
			},
		},
		{
			name: "Error: a partial delete leaves the plan sealed for a restarted process",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakeDelete, e.rel(fence.Objects.Get(1).Location)), Unsent: fakeNoConnection})
			},
			wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable, gone: []int{0}, resume: true,
		},
		{
			name:   "Error: a matching sealed version under a foreign lease is unavailable, not corrupt",
			leased: true, wantErr: true, wantType: errors.TypeTemporaryUnavailable, perm: rcRetryable, gone: []int{0}, resume: true,
		},
		{
			name: "Error: a changed ETag is corruption and records no completion",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				rel := e.rel(fence.Objects.Get(1).Location)
				o, _ := e.fb.object(rel)
				e.fb.seed(rel, o.Data)
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata, perm: rcPermanent, gone: []int{0},
		},
		{
			name: "Error: a handle with a forged digest",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				fence.Digest[0] ^= 1
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: empty candidate inventory needs no worker lease",
			prepare: func(_ *ggEnv, fence *catalog.DeletionFence) {
				fence.Objects = immutable.Slice[model.ObjectRef]{}
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: oversized candidate inventory needs no worker lease",
			prepare: func(_ *ggEnv, fence *catalog.DeletionFence) {
				fence.Objects = immutable.NewSlice(make([]model.ObjectRef, 4097))
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: empty first candidate location needs no worker lease",
			prepare: func(_ *ggEnv, fence *catalog.DeletionFence) {
				objects := fence.Objects.Copy()
				objects[0].Location = ""
				fence.Objects = immutable.NewSlice(objects)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: negative candidate length needs no worker lease",
			prepare: func(_ *ggEnv, fence *catalog.DeletionFence) {
				objects := fence.Objects.Copy()
				objects[1].Size = -1
				fence.Objects = immutable.NewSlice(objects)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: repeated candidate location needs no worker lease",
			prepare: func(_ *ggEnv, fence *catalog.DeletionFence) {
				objects := fence.Objects.Copy()
				objects[1].Location = objects[0].Location
				fence.Objects = immutable.NewSlice(objects)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: reversed candidate order needs no worker lease",
			prepare: func(_ *ggEnv, fence *catalog.DeletionFence) {
				objects := fence.Objects.Copy()
				objects[0], objects[1] = objects[1], objects[0]
				fence.Objects = immutable.NewSlice(objects)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent, noIO: true,
		},
		{
			name: "Error: a handle omitting a sealed candidate",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				fence.Objects = immutable.NewSlice(fence.Objects.Copy()[1:])
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: a handle with a changed candidate",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				objects := fence.Objects.Copy()
				objects[0].Size++
				fence.Objects = immutable.NewSlice(objects)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
		{
			name: "Error: an unknown plan",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				fence.ID = uuid.New().String()
			},
			wantErr: true, wantType: errors.TypeNotFound, perm: rcPermanent,
		},
		{
			name: "Error: a malformed plan ID",
			prepare: func(e *ggEnv, fence *catalog.DeletionFence) {
				fence.ID = strings.ToUpper(fence.ID)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		want := ggSorted(ggJoin(e.v1Only, []model.ObjectRef{e.orphan}))
		sealed, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want))
		if err != nil {
			t.Errorf("TestGCCompleteDeletion(%s): FenceDeletion: %v", test.name, err)
			continue
		}
		etags := ggEtags(t, e, want)
		fence := sealed
		if test.prepare != nil {
			test.prepare(e, &fence)
		}
		if test.leased {
			peer := e.fb.client("lease-on-candidate", 1)
			if _, err := peer.AcquireLease(t.Context(), blob.LeaseArgs{
				Location: want[1].Location, ID: fakeNewLease(), Duration: 15 * time.Second,
			}); err != nil {
				t.Fatal(err)
			}
		}

		before := len(e.fb.events())
		err = p.s.CompleteDeletion(t.Context(), fence)
		if test.noIO && len(e.fb.events()) != before {
			t.Errorf("%s: malformed handle reached Blob storage", test.name)
		}
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestGCCompleteDeletion(%s): %s", test.name, msg)
			continue
		}
		if lines := rcBodies(e.rcEnv); len(lines) != 0 {
			t.Errorf("TestGCCompleteDeletion(%s): %v", test.name, lines)
		}
		if msg := ggCheckDeletes(e, etags); msg != "" {
			t.Errorf("TestGCCompleteDeletion(%s): %s", test.name, msg)
		}
		ref := ggSweep(t, e, sealed.ID)
		if err != nil {
			for i, o := range want {
				if gone := slices.Contains(test.gone, i); e.exists(o) == gone {
					t.Errorf("TestGCCompleteDeletion(%s): candidate %d exists=%v after the failure, want %v", test.name, i, !gone, !gone)
				}
			}
			if ref.GetState() != storage.SweepState_SWEEP_STATE_SEALED {
				t.Errorf("TestGCCompleteDeletion(%s): a failed completion left the plan %v, want sealed", test.name, ref.GetState())
			}
			if !test.resume {
				continue
			}
			if test.leased {
				if fakeCodeOf(err) != "LeaseIdMissing" || len(ggDeletes(e)) != 2 {
					t.Fatalf("%s: expected one partial delete and one lease refusal, got %v (%v)", test.name, ggDeletes(e), err)
				}
				e.fb.clock.Advance(16 * time.Second)
			}
			q := e.open()
			list, err := q.s.SealedDeletions(t.Context())
			if err != nil || list.Len() != 1 {
				t.Errorf("TestGCCompleteDeletion(%s): a restarted process lists %d plans, %v; want the one sealed", test.name, list.Len(), err)
				continue
			}
			got := list.Get(0)
			if got.ID != sealed.ID || got.Digest != sealed.Digest || !slices.Equal(got.Objects.Copy(), sealed.Objects.Copy()) {
				t.Errorf("TestGCCompleteDeletion(%s): a restarted process lists %+v, want %+v", test.name, got, sealed)
				continue
			}
			if err := q.s.CompleteDeletion(t.Context(), got); err != nil {
				t.Errorf("TestGCCompleteDeletion(%s): resumed CompleteDeletion: %v", test.name, err)
				continue
			}
			p = q
			ref = ggSweep(t, e, sealed.ID)
		}

		for _, o := range want {
			if e.exists(o) {
				t.Errorf("TestGCCompleteDeletion(%s): %s survived its completed plan", test.name, o.Location)
			}
		}
		if ref.GetState() != storage.SweepState_SWEEP_STATE_COMPLETE {
			t.Errorf("TestGCCompleteDeletion(%s): the completed plan is %v, want complete", test.name, ref.GetState())
		}
		deletes := len(ggDeletes(e))
		if err := p.s.CompleteDeletion(t.Context(), sealed); err != nil {
			t.Errorf("TestGCCompleteDeletion(%s): completing again: %v", test.name, err)
		}
		if n := len(ggDeletes(e)); n != deletes {
			t.Errorf("TestGCCompleteDeletion(%s): completing again sent %d more deletes", test.name, n-deletes)
		}
		if list, err := p.s.SealedDeletions(t.Context()); err != nil || list.Len() != 0 {
			t.Errorf("TestGCCompleteDeletion(%s): SealedDeletions after completion: %d plans, %v", test.name, list.Len(), err)
		}
		if ref := ggSweep(t, e, sealed.ID); ref == nil {
			t.Errorf("TestGCCompleteDeletion(%s): completion removed the plan's permanent tombstone", test.name)
		}
		q := e.open()
		_, err = q.s.Pin(t.Context(), e.cursor(1, e.tables.OrdersV1.TableID))
		if msg := rcCheckErr(err, true, errors.TypeSnapshotExpired, rcPermanent); msg != "" {
			t.Errorf("TestGCCompleteDeletion(%s): Pin of the collected closure after completion: %s", test.name, msg)
		}
	}
}

// TestGCSealAdmission checks that a confirmed seal linearizes before later admissions: a cursor whose closure
// intersects the sealed plan is refused, and cursors disjoint from it are admitted, on a process that still retains
// the snapshot.
func TestGCSealAdmission(t *testing.T) {
	t.Parallel()

	e := newGGEnv(t, ggOptions{})
	p := e.open()
	e.expire(p)
	want := ggJoin(e.v1Only, []model.ObjectRef{e.orphan})
	if _, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(want)); err != nil {
		t.Fatalf("TestGCSealAdmission: FenceDeletion: %v", err)
	}
	q := e.open()
	ggObserve(t, e, q)

	tests := []struct {
		name    string
		args    catalog.PinArgs
		wantErr bool
	}{
		{name: "Error: a cursor of the sealed closure", args: e.cursor(1, e.tables.OrdersV1.TableID), wantErr: true},
		{name: "Success: a cursor of another table of the same snapshot", args: e.cursor(1, e.tables.Items.TableID)},
		{name: "Success: a cursor of the head", args: e.cursor(2, e.tables.OrdersV2.TableID, e.tables.Items.TableID)},
	}
	for _, test := range tests {
		_, err := q.s.Pin(t.Context(), test.args)
		if msg := rcCheckErr(err, test.wantErr, errors.TypeSnapshotExpired, rcPermanent); msg != "" {
			t.Errorf("TestGCSealAdmission(%s): %s", test.name, msg)
		}
	}
	if n := len(ggDeletes(e)); n != 0 {
		t.Errorf("TestGCSealAdmission: sealing sent %d deletes", n)
	}
	_, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan}))
	if msg := rcCheckErr(err, true, errors.TypePreconditionFailed, rcRetryable); msg != "" {
		t.Errorf("TestGCSealAdmission: fencing a sealed candidate again: %s", msg)
	}
	if n := len(ggRegistry(t, e).GetSweeps()); n != 1 {
		t.Errorf("TestGCSealAdmission: the registry holds %d plans, want 1", n)
	}
}

func TestGCSealedDeletions(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// prepare changes storage after two plans are sealed and the first is completed; it returns the IDs
		// SealedDeletions must list.
		prepare  func(e *ggEnv, first, second catalog.DeletionFence) []string
		wantErr  bool
		wantType errors.Type
	}{
		{
			name: "Success: lists only unfinished plans",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				return []string{second.ID}
			},
		},
		{
			name: "Error: a replaced unfinished plan fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				e.fb.seed("maintenance/sweeps/"+second.ID+".pb", []byte("not a plan"))
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: an unfinished plan damaged at rest fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				e.fb.corrupt("maintenance/sweeps/"+second.ID+".pb", []byte("not a plan"))
				return nil
			},
			wantErr: true, wantType: errors.TypeObjectUnavailable,
		},
		{
			name: "Error: a missing candidate manifest fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				for _, o := range e.fb.journal(fakeApplied, func(r fakeRequest) bool { return r.Op == fakePut }) {
					rel := strings.TrimPrefix(o.Request.Name, e.fb.base)
					if _, ok := e.fb.object(rel); ok && strings.HasPrefix(rel, "maintenance/candidates/") {
						e.fb.remove(rel)
					}
				}
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a missing roots manifest fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				o, _ := e.fb.object("maintenance/sweeps/" + second.ID + ".pb")
				plan := &storage.SweepRecord{}
				if err := proto.Unmarshal(o.Data, plan); err != nil {
					e.t.Fatalf("decoding plan %s: %v", second.ID, err)
				}
				e.fb.remove(e.rel(plan.GetRootsManifest().GetLocation()))
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a plan forged to name a control record fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				ggForge(e, second.ID, func(c *storage.Candidate) {
					o, _ := e.fb.object("control/lifetimes.pb")
					c.Object.Location = e.graph.Lifetimes.Location
					c.Object.Sha256 = hex.EncodeToString(o.Digest[:])
					c.Object.ByteLength = uint64(len(o.Data))
					c.Etag = string(o.ETag)
				})
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a sealed plan with a weak candidate version fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				ggForge(e, second.ID, func(c *storage.Candidate) { c.Etag = `W/"1"` })
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{
			name: "Error: a plan forged with a role its name does not give fails closed",
			prepare: func(e *ggEnv, _, second catalog.DeletionFence) []string {
				ggForge(e, second.ID, func(c *storage.Candidate) { c.Object.Role = storage.ObjectRole_OBJECT_ROLE_INDEX_RUN })
				return nil
			},
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
	}

	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		p := e.open()
		e.expire(p)
		first, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(e.v1Only))
		if err != nil {
			t.Errorf("TestGCSealedDeletions(%s): first FenceDeletion: %v", test.name, err)
			continue
		}
		second, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan}))
		if err != nil {
			t.Errorf("TestGCSealedDeletions(%s): second FenceDeletion: %v", test.name, err)
			continue
		}
		if err := p.s.CompleteDeletion(t.Context(), first); err != nil {
			t.Errorf("TestGCSealedDeletions(%s): CompleteDeletion: %v", test.name, err)
			continue
		}
		wantIDs := test.prepare(e, first, second)

		list, err := e.open().s.SealedDeletions(t.Context())
		if msg := rcCheckErr(err, test.wantErr, test.wantType, rcPermanent); msg != "" {
			t.Errorf("TestGCSealedDeletions(%s): %s", test.name, msg)
			continue
		}
		if err != nil {
			if !e.exists(e.orphan) {
				t.Errorf("TestGCSealedDeletions(%s): a corrupt plan's candidate was deleted", test.name)
			}
			if err := p.s.CompleteDeletion(t.Context(), second); err == nil {
				t.Errorf("TestGCSealedDeletions(%s): CompleteDeletion of a corrupt plan succeeded", test.name)
			}
			if e.exists(e.orphan) != true {
				t.Errorf("TestGCSealedDeletions(%s): CompleteDeletion of a corrupt plan deleted its candidate", test.name)
			}
			continue
		}
		var got []string
		for _, f := range list.All() {
			got = append(got, f.ID)
			if f.ID == second.ID && (f.Digest != second.Digest || !slices.Equal(f.Objects.Copy(), second.Objects.Copy())) {
				t.Errorf("TestGCSealedDeletions(%s): listed %+v, want %+v", test.name, f, second)
			}
		}
		if !slices.Equal(got, wantIDs) {
			t.Errorf("TestGCSealedDeletions(%s): listed plans %v, want %v", test.name, got, wantIDs)
		}
	}
}
