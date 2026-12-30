package catalog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"time"
	"uuid"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/internal/catalogname"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// pinTries bounds how often Pin checks its admission again because the current pointer or history frontiers changed
// before the gate.
const pinTries = 3

// pinning is a Pin request validated and authenticated outside the lifetime gate.
type pinning struct {
	args     PinArgs
	deadline time.Time
	// tx, identity and mode belong to a durable read or writer.
	tx       model.TransactionID
	identity storedIdentity
	mode     storage.ExecutionMode
	// names maps a plan's bound table UUIDs back to their names.
	names map[model.TableID]model.TableName
	// exact, when set, is the only current catalog on which this call may admit the transaction.
	exact *exactBase
	// head, if set, must match the sole source table on every admission attempt.
	head *TableHead
	// capture, when positive, is the most distinct closure objects that [Store.Protect] captures from the admission
	// that registers; zero, as Pin and pinExact leave it, captures nothing.
	capture int
	// objects is the exact closure membership of the admission whose registration succeeded, keyed by location and
	// digest, when capture is positive; pin sets it only once that registration is durable and nil otherwise.
	objects map[model.ObjectKey]ClosureObject
}

// exactBase identifies an authenticated snapshot, its record and generation. An admission pinned to it cannot
// move to another current catalog, even one containing the same tables.
type exactBase struct {
	snapshot   model.SnapshotID
	record     model.ObjectRef
	generation model.GenerationID
}

// admission is a pin checked against one authenticated current pointer.
type admission struct {
	view     verified
	selected model.ImCatalogSnapshot
	digest   model.Digest
	// history is the copy of the history frontiers that judged admission's historical roots.
	history frontiers
	// roots are the protected snapshots, sorted by ID: the selected snapshot and any restore roots.
	roots []*storage.SnapshotRef
	// closures are the blob names of each root's required closure, checked against sweep tombstones in the gate.
	closures []closure
	// objects is every root's closure membership, keyed by location and digest, when the pin captures it, and nil
	// otherwise.
	objects map[model.ObjectKey]ClosureObject
}

// closure is one protected root's required data closure: the blob names that the gate checks against sweep
// tombstones and the checked objects those names came from.
type closure struct {
	snapshot model.SnapshotID
	names    []string
	// objects are the resolved closure objects that closureNames checked, in the resolver's order with any repeats.
	objects immutable.Slice[ClosureObject]
	// historical marks a retained historical root, which expires rather than being corrupt when its closure was swept.
	historical bool
	// until, for a historical root, is the server time after which its history retention certainly ended, or zero
	// while no verified observation bounds it.
	until time.Time
}

// Pin admits a lifetime registration on an authenticated snapshot. Outside the lifetime gate it authenticates the
// caller, reads the current catalog, selects the root snapshot, checks a transaction's plan against it, authorizes
// access by current grants and resolves the root's required data closure. In a gate-only section it then checks that
// closure against every sweep tombstone, requires the current pointer to be unchanged, writes the roots manifest and
// any attempt intent and persists the registration before returning. A durable read's attempt is allocated in that
// section; a writer's is the one its held reservation allocated. A writer's ticket must present exactly the facts
// Reserve issued it with, whatever its ExpiresAt, or Pin is a permanent InvalidArgument; Pin then uses its own copy of
// those facts, so the caller's ticket is not read again. The holder renews the registration with Renew and ends it
// with Release only after its I/O has stopped. The limited dispatcher refuses a cursor insertion with a permanent
// UnsupportedOperation if it would leave insufficient registry revisions for individual releases.
func (s *Store) Pin(ctx context.Context, args PinArgs) (Pinned, error) {
	if err := s.begin(ctx); err != nil {
		return Pinned{}, err
	}
	defer s.end()

	p, err := s.pinning(ctx, args)
	if err != nil {
		return Pinned{}, err
	}
	return s.pin(ctx, &p)
}

// PinWriterAt is [Store.Pin] for a writer whose plan was built on an observed current view. At each admission
// it compares the snapshot ID, record location and digest, and generation against the authenticated current catalog.
// The view supplies an expectation, not authority. Neither its ETag nor its table contents are used as evidence.
// Missing or inconsistent snapshot IDs, a missing location or generation, or a non-writer pin is InvalidArgument.
// The digest is compared as bytes, not used as a presence marker. A changed base fails with permanent
// PreconditionFailed rather than rebasing. That classification alone does not distinguish a stale base from a lost
// ticket. The restriction
// is per call, not stored on the identity or reservation: never fall back to ordinary Pin after refusal.
// All ordinary writer requirements and cleanup obligations still apply; registration does not authorize publication.
func (s *Store) PinWriterAt(ctx context.Context, args PinArgs, base View) (Pinned, error) {
	if err := s.begin(ctx); err != nil {
		return Pinned{}, err
	}
	defer s.end()
	if base.Pointer.SnapshotID.IsZero() || base.Pointer.SnapshotID != base.Snapshot.GetID() ||
		base.Pointer.Snapshot.Location == "" || base.Snapshot.GetGeneration().IsZero() {
		return Pinned{}, errors.ErrInvalidArgument(ctx, errors.New("writer planning view requires matching snapshot IDs, record location and generation"))
	}
	return s.pinExact(ctx, args, exactBase{snapshot: base.Pointer.SnapshotID, record: base.Pointer.Snapshot, generation: base.Snapshot.GetGeneration()})
}

// pinExact is Pin of a writer on exactly base, once the store is open. Each admission requires the authenticated
// current catalog to be base before checking the plan's grants or writing the registration; a mismatch fails rather than
// admitting the writer on a newer catalog.
func (s *Store) pinExact(ctx context.Context, args PinArgs, base exactBase) (Pinned, error) {
	if args.Kind != PinWriter {
		return Pinned{}, errors.ErrInvalidArgument(ctx, errors.New("exact writer admission requires a writer pin"))
	}
	p, err := s.pinning(ctx, args)
	if err != nil {
		return Pinned{}, err
	}
	p.exact = &base
	return s.pin(ctx, &p)
}

// pin admits p, checking its admission again while the current pointer or history frontiers change before the gate.
func (s *Store) pin(ctx context.Context, p *pinning) (Pinned, error) {
	for try := 1; ; try++ {
		a, err := s.admission(ctx, p)
		if err != nil {
			return Pinned{}, err
		}
		pinned, again, err := s.register(ctx, p, &a)
		if !again {
			if err == nil {
				p.objects = a.objects
			}
			return pinned, err
		}
		if try == pinTries {
			return Pinned{}, unavailable(ctx, "the current catalog pointer or history frontiers changed during each of %d admissions", pinTries)
		}
	}
}

// pinning validates and authenticates a Pin request. A writer's pinning carries this process's issued copy of its
// ticket in place of the caller's.
func (s *Store) pinning(ctx context.Context, args PinArgs) (pinning, error) {
	p := pinning{args: args, deadline: args.Deadline.UTC()}
	invalid := func(format string, a ...any) (pinning, error) {
		return pinning{}, errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
	}
	if err := distinctIDs(args.Sources); err != nil {
		return invalid("sources %v", err)
	}
	switch args.Kind {
	case PinCursor:
		switch {
		case args.Identity != nil || args.Command.Valid() || args.Plan != nil || args.Reservation != nil:
			return invalid("a cursor has no transaction identity, command, plan or reservation")
		case args.Principal == (model.Principal{}):
			return invalid("a cursor requires its principal")
		}
		if err := s.prove(ctx, args.Credential, args.Principal); err != nil {
			return pinning{}, err
		}
		// A cursor's deadline is checked against the server time of the current pointer read in admission.
		return p, nil
	case PinDurableRead, PinWriter:
	default:
		return invalid("pin kind %d is unknown", args.Kind)
	}

	mode, writer := model.ModeReadOnly, args.Kind == PinWriter
	if writer {
		mode = model.ModePublication
	}
	cmd := args.Command
	switch {
	case args.Identity == nil || args.Plan == nil || !cmd.Valid():
		return invalid("a transaction pin requires its identity, frozen command and plan")
	case cmd.Mode() != mode || args.Identity.Mode != mode:
		return invalid("the command's execution mode does not match the pin kind")
	case writer != (args.Reservation != nil):
		return invalid("exactly a writer pin carries its publication reservation")
	case !args.Snapshot.IsZero():
		return invalid("a transaction pins the current snapshot")
	case args.Principal != (model.Principal{}) && args.Principal != cmd.Principal():
		return invalid("the principal is not the command's")
	}
	identity, err := s.reload(ctx, *args.Identity, cmd)
	if err != nil {
		return pinning{}, err
	}
	if err := s.prove(ctx, args.Credential, cmd.Principal()); err != nil {
		return pinning{}, err
	}
	proof, err := s.timeProof(ctx, identity.timing)
	if err != nil {
		return pinning{}, err
	}
	if err := s.admittedDeadline(ctx, args.Deadline, identity.record.GetAdmittedDeadline().AsTime(), proof); err != nil {
		return pinning{}, err
	}
	p.args.Principal = cmd.Principal()
	p.tx, p.identity, p.mode = args.Identity.Transaction, identity, storedMode(mode)
	if writer {
		hold, err := s.hold(ctx, *args.Reservation)
		if err != nil {
			return pinning{}, err
		}
		// Admission and the gate read the store-owned issued ticket, which the caller cannot change while Pin runs.
		t := hold.issued
		switch {
		case t.Transaction != p.tx || !sameRef(t.Identity, identity.ref):
			return invalid("the publication ticket is for another transaction")
		case p.deadline.After(t.Deadline):
			return invalid("the deadline is after the publication reservation's hard deadline")
		}
		p.args.Reservation = &t
	}
	p.names = make(map[model.TableID]model.TableName, args.Plan.Bindings.Len())
	for name, id := range args.Plan.Bindings.All() {
		if _, ok := p.names[id]; ok {
			return invalid("table %s is bound to two names", id)
		}
		p.names[id] = name
	}
	return p, nil
}

// distinctIDs requires non-nil, distinct table UUIDs.
func distinctIDs(ids immutable.Slice[model.TableID]) error {
	seen := make(map[model.TableID]bool, ids.Len())
	for _, id := range ids.All() {
		if id.IsZero() || seen[id] {
			return fmt.Errorf("has a nil or repeated table UUID %q", id)
		}
		seen[id] = true
	}
	return nil
}

// holds reports whether s holds v.
func holds[T comparable](s immutable.Slice[T], v T) bool {
	for _, x := range s.All() {
		if x == v {
			return true
		}
	}
	return false
}

// equalSlices reports whether a and b hold equal elements in the same order.
func equalSlices[T comparable](a, b immutable.Slice[T]) bool {
	if a.Len() != b.Len() {
		return false
	}
	for i := range a.Len() {
		if a.Get(i) != b.Get(i) {
			return false
		}
	}
	return true
}

// admission checks a validated pin against the authenticated current catalog. A writer's execution check, against the
// current catalog alone, precedes any read of its restore roots, which are then verified against the current ancestry
// and retention, and its restores against their sources, before any closure is read. A protected cursor's expected
// table head and closure inputs use the same selected snapshot's table index, never a later current snapshot.
func (s *Store) admission(ctx context.Context, p *pinning) (admission, error) {
	v, err := s.current(ctx)
	if err != nil {
		return admission{}, err
	}
	if p.exact != nil {
		if err := exactly(ctx, v, *p.exact); err != nil {
			return admission{}, err
		}
	}
	base := v.view.Snapshot
	a := admission{view: v, selected: base, digest: v.digest, history: s.history.load()}
	if p.args.Kind == PinCursor {
		if err := s.admittedDeadline(ctx, p.args.Deadline, time.Time{}, v.proof); err != nil {
			return admission{}, err
		}
	}
	if t := p.args.Reservation; t != nil && t.Generation != base.GetGeneration() {
		return admission{}, lost(ctx, "publication ticket %s was reserved in generation %s, not the current generation %s",
			t.ID, t.Generation, base.GetGeneration())
	}

	var byID tableIndex
	plan := p.args.Plan
	if plan != nil {
		byID = tablesByID(base)
		if err := checkPlan(ctx, *plan, base, byID, p.mode); err != nil {
			return admission{}, err
		}
		for _, id := range p.args.Sources.All() {
			if _, ok := byID[id]; !ok || !holds(plan.Sets.Reads, id) {
				return admission{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("source table %s is not an existing effective read", id))
			}
		}
	}

	access := s.args.Dependencies.Access
	if err := access.CheckRead(ctx, ReadCheck{Principal: p.args.Principal, Sources: p.args.Sources, Current: base}); err != nil {
		return admission{}, err
	}
	if plan != nil {
		check := ExecuteCheck{Principal: p.args.Principal, Command: p.args.Command, Plan: *plan, Current: base}
		if err := access.CheckExecute(ctx, check); err != nil {
			return admission{}, err
		}
	}
	if p.args.Kind == PinWriter {
		check := PublisherCheck{
			Stage: StageAdmission, Command: p.args.Command, Base: v.view, Current: v.view, Plan: *plan,
			Incarnation: s.args.Incarnation,
		}
		if err := s.args.Dependencies.Publishers.CheckPublisher(ctx, check); err != nil {
			return admission{}, err
		}
	}
	var restores []root
	if plan != nil {
		seen := map[model.SnapshotID]bool{base.GetID(): true}
		sources := make([]model.ImCatalogSnapshot, 0, plan.RestoreRoots.Len())
		for _, id := range plan.RestoreRoots.All() {
			if id.IsZero() || seen[id] {
				return admission{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("restore root %q is not a distinct historical snapshot", id))
			}
			seen[id] = true
			r, err := s.retained(ctx, v, a.history, id)
			if err != nil {
				return admission{}, err
			}
			restores, sources = append(restores, r), append(sources, r.snapshot)
		}
		if err := restoreBindings(ctx, p.args.Command, base, sources); err != nil {
			return admission{}, err
		}
	}

	var selected *root
	if id := p.args.Snapshot; !id.IsZero() && id != base.GetID() {
		r, err := s.retained(ctx, v, a.history, id)
		if err != nil {
			return admission{}, err
		}
		a.selected, a.digest, selected = r.snapshot, r.digest, &r
	}
	a.roots = append(a.roots, s.snapshotRef(&a.selected, a.digest))

	var ids []immutable.Slice[model.TableID]
	if byID == nil || selected != nil {
		byID = tablesByID(a.selected)
	}
	if plan == nil {
		for _, id := range p.args.Sources.All() {
			table, ok := byID[id]
			if !ok {
				return admission{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("source table %s is not in snapshot %s", id, a.selected.GetID()))
			}
			if h := p.head; h != nil {
				if h.Record != (model.ObjectKey{}) && h.Record != model.NewObjectKey(a.roots[0].Location, a.digest) {
					return admission{}, errors.ErrInvalidArgument(ctx, errors.New("source catalog record differs from selected snapshot"))
				}
				ref := table.GetMetadata()
				if table.GetName() != h.Name || model.NewObjectKey(ref.Location, ref.Digest) != h.Metadata {
					return admission{}, errors.ErrInvalidArgument(ctx, errors.New("source table head differs from selected snapshot"))
				}
			}
		}
		ids = []immutable.Slice[model.TableID]{p.args.Sources}
	} else {
		ids = []immutable.Slice[model.TableID]{plan.Sets.Reads, plan.Sets.Writes}
	}
	c, err := s.resolveTables(ctx, a.selected, selected, byID.take(ids...))
	if err != nil {
		return admission{}, err
	}
	a.closures = append(a.closures, c)

	for i := range restores {
		r := &restores[i]
		a.roots = append(a.roots, s.snapshotRef(&r.snapshot, r.digest))
		c, err := s.resolveTables(ctx, r.snapshot, r, tablesByID(r.snapshot).take(ids...))
		if err != nil {
			return admission{}, err
		}
		a.closures = append(a.closures, c)
	}
	slices.SortFunc(a.roots, func(x, y *storage.SnapshotRef) int { return strings.Compare(x.GetSnapshotId(), y.GetSnapshotId()) })
	if p.capture > 0 {
		if a.objects, err = captured(ctx, p.capture, a.closures); err != nil {
			return admission{}, err
		}
	}
	return a, nil
}

// captured returns the exact membership of closures, each object keyed by its location and digest. closureNames has
// already checked every object's role, length and scope. An object listed again with another length or role is a permanent
// CorruptMetadata error, and a membership of more than limit distinct objects a permanent resource ResourceExhausted
// error; the map never holds more than limit objects.
func captured(ctx context.Context, limit int, closures []closure) (map[model.ObjectKey]ClosureObject, error) {
	objects := map[model.ObjectKey]ClosureObject{}
	for _, c := range closures {
		for _, o := range c.objects.All() {
			key := model.NewObjectKey(o.Ref.Location, o.Ref.Digest)
			if prev, ok := objects[key]; ok {
				if prev != o {
					return nil, corrupt(ctx, "closure of snapshot %s has object %s with two lengths or roles", c.snapshot, o.Ref.Location)
				}
				continue
			}
			if len(objects) == limit {
				cause := fmt.Errorf("the protected closures hold more than the read root's limit of %d objects", limit)
				return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(cause, errors.ErrPermanent))
			}
			objects[key] = o
		}
	}
	return objects, nil
}

// restoreBindings checks that each restore of cmd reads its table from a verified source, base or one of sources by
// the restore's source snapshot ID, that holds the table under its restored name with the restore's source table UUID,
// which must also be the table's UUID in base. A violation is an InvalidArgument error, whatever the execution check
// allowed: a restore root without the table, or whose table under the name has another UUID, cannot be restored.
func restoreBindings(ctx context.Context, cmd model.FrozenCommand, base model.ImCatalogSnapshot, sources []model.ImCatalogSnapshot) error {
	c := cmd.Command()
	if c.Type() != model.CommandTypeRequest {
		return nil
	}
	return c.Request().VisitRestores(ctx, func(i int, r model.RestoreSelection) error {
		snapshot, table := r.Source, r.Table
		source := base
		if snapshot != base.GetID() {
			j := slices.IndexFunc(sources, func(s model.ImCatalogSnapshot) bool { return s.GetID() == snapshot })
			if j < 0 {
				return errors.ErrInvalidArgument(ctx,
					fmt.Errorf("operation %d restores from snapshot %s, which is not a verified restore root", i, snapshot))
			}
			source = sources[j]
		}
		historical, held := source.GetTables().Get(r.Name)
		current, live := base.GetTables().Get(r.Name)
		if !held || !live || historical.GetID() != table || current.GetID() != table {
			return errors.ErrInvalidArgument(ctx,
				fmt.Errorf("operation %d restores table %s, which snapshot %s does not hold under its current name", i, table, snapshot))
		}
		return nil
	})
}

// tableIndex is a caller-owned lookup of the table records from one immutable snapshot.
type tableIndex map[model.TableID]model.ImTable

// tablesByID indexes only snapshot, so each caller can consume its own selection without changing catalog data.
func tablesByID(snapshot model.ImCatalogSnapshot) tableIndex {
	tables := snapshot.GetTables()
	byID := make(map[model.TableID]model.ImTable, tables.Len())
	for _, t := range tables.All() {
		byID[t.GetID()] = t
	}
	return byID
}

func (s *chainVerifier) snapshotRef(snapshot *model.ImCatalogSnapshot, digest model.Digest) *storage.SnapshotRef {
	return &storage.SnapshotRef{
		SnapshotId: snapshot.GetID().String(), Location: s.layout.location(snapshotName(snapshot.GetID())),
		Sha256: digestText(digest), Sequence: snapshot.GetSequence(),
	}
}

// checkPlan checks a transaction's plan against its base snapshot. Every binding UUID is non-nil and an existing name
// keeps its table's UUID; a name absent from the base is a provisional create of a valid identifier with a UUID no base
// table has. The effective reads and writes are distinct bound UUIDs, a read-only plan writes nothing, and the
// definition digests cover exactly the effective tables.
func checkPlan(ctx context.Context, plan ExecutionPlan, base model.ImCatalogSnapshot, byID map[model.TableID]model.ImTable, mode storage.ExecutionMode) error {
	invalid := func(format string, a ...any) error { return errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...)) }
	bound := make(map[model.TableID]bool, plan.Bindings.Len())
	tables := base.GetTables()
	for name, id := range plan.Bindings.All() {
		if id.IsZero() {
			return invalid("table %s.%s is bound to the nil UUID", name.Namespace(), name.Name())
		}
		if t, ok := tables.Get(name); ok {
			if t.GetID() != id {
				return invalid("table %s.%s is bound to %s, not its UUID %s", name.Namespace(), name.Name(), id, t.GetID())
			}
		} else {
			if _, ok := byID[id]; ok {
				return invalid("provisional table %s.%s is bound to existing table %s", name.Namespace(), name.Name(), id)
			}
			if !identifier(name.Namespace()) || !identifier(name.Name()) {
				return invalid("provisional table name %q.%q is not a valid identifier", name.Namespace(), name.Name())
			}
		}
		bound[id] = true
	}
	effective := map[model.TableID]bool{}
	for i, ids := range []immutable.Slice[model.TableID]{plan.Sets.Reads, plan.Sets.Writes} {
		if err := distinctIDs(ids); err != nil {
			return invalid("effective %s %v", [...]string{"reads", "writes"}[i], err)
		}
		for _, id := range ids.All() {
			if !bound[id] {
				return invalid("effective table %s is not bound to a name", id)
			}
			effective[id] = true
		}
	}
	if mode == storage.ExecutionMode_EXECUTION_MODE_READ_ONLY && plan.Sets.Writes.Len() != 0 {
		return invalid("a read-only plan has effective writes")
	}
	if plan.Sets.Definitions.Len() != len(effective) {
		return invalid("definition digests do not cover exactly the effective tables")
	}
	for id := range plan.Sets.Definitions.All() {
		if !effective[id] {
			return invalid("definition digest of table %s is not of an effective table", id)
		}
	}
	return nil
}

// identifier reports whether s is a valid table namespace or name.
func identifier(s string) bool {
	return catalogname.Valid(s)
}

// retained returns the historical snapshot id of the verified current ancestry, unless its history retention window
// certainly ended. The walk from v's head down to id passes through the frontiers of f that bound the window.
func (s *Store) retained(ctx context.Context, v verified, f frontiers, id model.SnapshotID) (root, error) {
	c := f.cover()
	cur, digest := v.view.Snapshot, v.digest
	c.visit(historyRefOf(&cur, digest))
	for cur.GetID() != id {
		if cur.GetSequence() == 0 {
			return root{}, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound,
				errors.Join(fmt.Errorf("snapshot %s is not in the current catalog's ancestry", id), errors.ErrPermanent))
		}
		parent, pdigest, err := s.parent(ctx, cur)
		if err != nil {
			return root{}, err
		}
		cur, digest = parent, pdigest
		c.visit(historyRefOf(&cur, digest))
	}
	r := root{snapshot: cur, digest: digest}
	until, gone, err := c.end(cur.GetSequence()+1, s.args.Retention.History)
	switch {
	case err != nil:
		return root{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	case gone:
		return root{}, expired(ctx, id)
	case until.IsZero():
		return r, nil
	}
	r.until = until
	gone, err = v.proof.expired(s.clock.now(), until)
	if err != nil {
		// Without a fresh server time the window is not known to have ended; the gate checks it again.
		return r, nil
	}
	if gone {
		return root{}, expired(ctx, id)
	}
	return r, nil
}

// root is a retained historical snapshot and when its history retention certainly ended, or zero while unknown.
type root struct {
	snapshot model.ImCatalogSnapshot
	digest   model.Digest
	until    time.Time
}

func expired(ctx context.Context, id model.SnapshotID) error {
	return errors.E(ctx, errors.CatCatalog, errors.TypeSnapshotExpired,
		errors.Join(fmt.Errorf("snapshot %s is outside the history retention window", id), errors.ErrPermanent))
}

// take removes and returns the present records in first-requested order across all sets. Absent IDs are ignored.
func (byID tableIndex) take(ids ...immutable.Slice[model.TableID]) []model.ImTable {
	var tables []model.ImTable
	for _, set := range ids {
		for _, id := range set.All() {
			if t, ok := byID[id]; ok {
				tables = append(tables, t)
				delete(byID, id)
			}
		}
	}
	return tables
}

// resolveTables resolves distinct tables already selected from snap, validating the returned objects against
// those same table records. An empty selection needs no resolver call, but still carries its history retention.
func (s *Store) resolveTables(ctx context.Context, snap model.ImCatalogSnapshot, hist *root, tables []model.ImTable) (closure, error) {
	c := closure{snapshot: snap.GetID()}
	if hist != nil {
		c.historical, c.until = true, hist.until
	}
	if len(tables) == 0 {
		return c, nil
	}
	ids := make([]model.TableID, len(tables))
	for i := range tables {
		ids[i] = tables[i].GetID()
	}
	objects, err := s.args.Dependencies.Closure.Resolve(ctx, ClosureArgs{Snapshot: snap, Tables: immutable.NewSlice(ids)})
	if err != nil {
		return closure{}, err
	}
	if c.names, err = s.closureNames(ctx, snap, tables, objects); err != nil {
		return closure{}, err
	}
	c.objects = objects
	return c, nil
}

// register runs Pin's gate-only section. It reports again when the current pointer, or the history frontiers that
// judged a historical root, changed since admission was checked.
func (s *Store) register(ctx context.Context, p *pinning, a *admission) (_ Pinned, _ bool, err error) {
	// The dispatcher's capacity cut is refreshed and new sweep plans are read before the gate's budget starts, so the
	// section only reads plans registered meanwhile.
	if err := s.refresh(ctx); err != nil {
		return Pinned{}, false, err
	}
	if err := s.preloadTombstones(ctx); err != nil {
		return Pinned{}, false, err
	}
	sec, err := s.enter(ctx, false)
	if err != nil {
		return Pinned{}, false, err
	}
	defer sec.finish(ctx, &err)

	r, err := sec.registry()
	if err != nil {
		return Pinned{}, false, err
	}
	sets, err := s.tombstoned(sec.ctx, r.record.GetSweeps())
	if err != nil {
		return Pinned{}, false, err
	}
	obj, err := s.get(sec.ctx, currentName, maxRecordBytes)
	if err != nil {
		return Pinned{}, false, err
	}
	if obj.etag != a.view.view.ETag || !bytes.Equal(obj.data, a.view.pointer.data) {
		return Pinned{}, true, nil
	}
	if a.history != s.history.load() {
		for _, c := range a.closures {
			if c.historical {
				return Pinned{}, true, nil
			}
		}
	}
	for _, c := range a.closures {
		if c.historical && !c.until.IsZero() {
			gone, err := sec.expired(c.until)
			if err != nil {
				return Pinned{}, false, err
			}
			if gone {
				return Pinned{}, false, expired(ctx, c.snapshot)
			}
		}
		if name := buried(sets, c.names, nil); name != "" {
			if c.historical {
				return Pinned{}, false, expired(ctx, c.snapshot)
			}
			return Pinned{}, false, corrupt(ctx, "snapshot %s's closure object %s is tombstoned by a sweep", c.snapshot, name)
		}
	}
	ok, err := sec.usable(p.deadline)
	if err != nil {
		return Pinned{}, false, err
	}
	if !ok {
		return Pinned{}, false, errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded,
			errors.Join(errors.New("pin deadline passed during admission"), errors.ErrPermanent))
	}
	now, err := sec.now()
	if err != nil {
		return Pinned{}, false, err
	}

	var st status
	var n model.AttemptID
	switch p.args.Kind {
	case PinWriter:
		if st, n, err = s.writerAttempt(sec, &r, p); err != nil {
			return Pinned{}, false, err
		}
	case PinDurableRead:
		if st, n, err = s.readAttempt(sec, &r, p, now); err != nil {
			return Pinned{}, false, err
		}
	}
	pinned, err := s.persist(sec, &r, p, a, st, n, now)
	return pinned, false, err
}

// writerAttempt checks in the gate that this process still holds the writer's reservation and that its attempt is
// still admitting.
func (s *Store) writerAttempt(sec *section, r *registry, p *pinning) (status, model.AttemptID, error) {
	ctx, t := sec.ctx, *p.args.Reservation
	hold, err := s.hold(ctx, t)
	if err != nil {
		return status{}, 0, err
	}
	res := r.record.GetReservation()
	if !s.holds(res, hold) || !s.clock.now().Before(hold.lease.expires) {
		return status{}, 0, lost(ctx, "publication reservation of ticket %s was lost or expired", t.ID)
	}
	ok, err := sec.usable(res.GetExpiresAt().AsTime())
	if err != nil {
		return status{}, 0, err
	}
	if !ok {
		return status{}, 0, lost(ctx, "publication reservation of ticket %s may have expired", t.ID)
	}
	st, err := s.status(ctx, p.tx, p.args.Identity.Digest, p.mode)
	if err != nil {
		return status{}, 0, err
	}
	if a := st.active(); a == nil || a.GetAttemptId() != uint64(t.Attempt) || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
		return status{}, 0, lost(ctx, "attempt %d of publication ticket %s is no longer admitting", t.Attempt, t.ID)
	}
	return st, t.Attempt, nil
}

// readAttempt refuses any prior durable attempt for an exact declared read. For other durable reads it
// resolves an earlier active attempt, which must have stopped, and allocates a new one in
// memory only, after checking that the status keeps room for its terminal entry. persist saves it, beginning the
// attempt's work with its completion budget.
func (s *Store) readAttempt(sec *section, r *registry, p *pinning, now time.Time) (status, model.AttemptID, error) {
	ctx := sec.ctx
	st, err := s.status(ctx, p.tx, p.args.Identity.Digest, p.mode)
	if err != nil {
		return status{}, 0, err
	}
	if p.exact != nil && st.latest() != nil {
		return status{}, 0, errors.E(ctx, errors.CatConflict, errors.TypeAlreadyExists,
			errors.Join(errors.New("declared read already has a durable attempt"), errors.ErrPermanent))
	}
	if a := st.active(); a != nil {
		cause := errors.E(ctx, errors.CatConflict, errors.TypeTemporaryUnavailable,
			errors.New("the durable read was admitted again"))
		if err := sec.resolve(*r, p.tx, model.AttemptID(a.GetAttemptId()), cause, false); err != nil {
			return status{}, 0, err
		}
		if err := sec.saveRegistry(r, anchor); err != nil {
			return status{}, 0, err
		}
		if st, err = s.status(ctx, p.tx, p.args.Identity.Digest, p.mode); err != nil {
			return status{}, 0, err
		}
	}
	n, err := st.allocate(ctx, now)
	if err != nil {
		return status{}, 0, err
	}
	if err := st.room(ctx, s.headroom); err != nil {
		return status{}, 0, err
	}
	return st, n, nil
}

// persist saves a durable read's allocated attempt, beginning its work, writes the roots manifest and any attempt
// intent, persists the registration and moves an attempt to NEW. A cursor's writes are standalone growth; an
// attempt's are growth of its work, and its status writes are required completion backed by the work's budget.
func (s *Store) persist(sec *section, r *registry, p *pinning, a *admission, st status, n model.AttemptID, now time.Time) (Pinned, error) {
	ctx := sec.ctx
	attempt := p.tx != ""
	// abandon reports that a failure leaves the attempt unable to complete admission: a durable read's attempt was
	// saved by this section and a writer's has an intent naming this registration.
	abandon, registered := false, false
	fail := func(err error) (Pinned, error) {
		if attempt && abandon && kindOf(err) != errors.TypeIndeterminateCommit && !sec.outstanding {
			if cerr := sec.unpin(r, p, n, registered, err); cerr != nil {
				err = errors.Join(err, fmt.Errorf("abandoning attempt %d: %w", n, cerr))
			}
		}
		return Pinned{}, err
	}

	prefixes, err := s.outputPrefixes(ctx, p, n)
	if err != nil {
		return fail(err)
	}
	rootsData, err := encode(ctx, &storage.RootsRecord{FormatVersion: recordFormat, Snapshots: a.roots, OutputPrefixes: prefixes})
	if err != nil {
		return fail(err)
	}
	rootsRel := rootsName(digestText(sha256.Sum256(rootsData)))
	rootsRef := model.ObjectRef{Location: s.layout.location(rootsRel), Digest: sha256.Sum256(rootsData), Size: int64(len(rootsData))}
	regID := model.RegistrationID(uuid.New())
	expires, stop, err := sec.expiry(p.deadline)
	if err != nil {
		return fail(err)
	}
	g := &storage.Registration{
		Id: regID.String(), Incarnation: s.args.Incarnation, Kind: storage.RegistrationKind_REGISTRATION_KIND_READER,
		State: storage.RegistrationState_REGISTRATION_STATE_LIVE, RootSnapshot: s.snapshotRef(&a.selected, a.digest),
		RootManifest:   &storage.Ref{Location: rootsRef.Location, Sha256: digestText(rootsRef.Digest)},
		OutputPrefixes: prefixes, ExpiresAt: storedTime(expires), AbsoluteDeadline: storedTime(p.deadline),
	}
	if p.args.Kind == PinWriter {
		g.Kind = storage.RegistrationKind_REGISTRATION_KIND_WRITER
	}
	var intentData []byte
	var intentRef model.ObjectRef
	if attempt {
		intent := s.intentRecord(p, a, n, prefixes, now)
		intent.RegistrationId, intent.RootManifest = g.GetId(), g.RootManifest
		if intentData, err = encode(ctx, intent); err != nil {
			return fail(err)
		}
		intentRef = model.ObjectRef{Location: s.layout.location(intentName(p.tx, n)), Digest: sha256.Sum256(intentData), Size: int64(len(intentData))}
		g.Attempt = &storage.RegistrationAttempt{
			TransactionId: string(p.tx), AttemptId: uint64(n),
			Intent: &storage.Ref{Location: intentRef.Location, Sha256: digestText(intentRef.Digest)},
		}
	}
	cls := standalone
	if attempt {
		cls = growth(attemptWork(p.tx, n))
	}
	if p.args.Kind == PinDurableRead {
		if err := sec.saveStatus(&st, beginning(attemptWork(p.tx, n), attemptBudget)); err != nil {
			return fail(err)
		}
		abandon = true
	}

	if _, err := s.create(ctx, rootsRel, rootsData, cls); err != nil {
		return fail(err)
	}
	if attempt {
		if _, err := s.create(ctx, intentName(p.tx, n), intentData, cls); err != nil {
			if errors.Is(err, errExists) {
				err = lost(ctx, "attempt %d of transaction %s already has another intent", n, p.tx)
			}
			return fail(err)
		}
		abandon = true
	}
	if err := sec.admit(*r, g); err != nil {
		return fail(err)
	}
	if p.args.Kind == PinDurableRead {
		cls.register = regID
	}
	if err := sec.saveRegistry(r, cls); err != nil {
		return fail(err)
	}
	registered = true
	if attempt {
		at := st.get(n)
		at.Phase = storage.AttemptPhase_ATTEMPT_PHASE_NEW
		at.Execution = &storage.AttemptExecution{
			Intent: g.GetAttempt().GetIntent(), RegistrationId: regID.String(), BaseEtag: string(a.view.view.ETag),
		}
		at.UpdatedAt = storedTime(now)
		if err := sec.saveStatus(&st, backed(attemptWork(p.tx, n))); err != nil {
			return fail(err)
		}
	}

	roots := make([]model.ObjectRef, 0, len(a.roots))
	for _, root := range a.roots {
		ref, err := snapshotRefOf(ctx, root)
		if err != nil {
			return Pinned{}, err
		}
		roots = append(roots, ref)
	}
	reg := model.Registration{
		ID: regID, Roots: immutable.NewSlice(roots), Deadline: p.deadline,
		ExpiresAt: stop, StoredExpiry: g.ExpiresAt.AsTime(), Incarnation: s.args.Incarnation, Transaction: p.tx, Attempt: n,
		Snapshot: a.selected.GetID(), RootManifest: rootsRef, Intent: intentRef,
	}
	if p.args.Plan != nil {
		reg.Dependencies = p.args.Plan.Sets
	}
	view := View{Pointer: a.view.view.Pointer, Snapshot: a.selected, ETag: a.view.view.ETag}
	return Pinned{View: view, Registration: reg}, nil
}

// unpin fails the admission of an attempt a definite failure left admitting, and closes its registration if it was
// saved. The registration is closed only once the attempt's terminal status is confirmed saved and its evidence
// verifies. It returns the error that stopped it; whatever it leaves is resolved by the attempt's next resolution.
func (sec *section) unpin(r *registry, p *pinning, n model.AttemptID, registered bool, cause error) error {
	if err := sec.live(); err != nil {
		return err
	}
	st, err := sec.s.status(sec.ctx, p.tx, p.args.Identity.Digest, p.mode)
	if err != nil {
		return err
	}
	if err := sec.abandon(&st, n, cause); err != nil {
		return err
	}
	a := st.get(n)
	if a == nil || !terminal(a) || !registered {
		return nil
	}
	if err := sec.s.proven(sec.ctx, st, a, p.identity); err != nil {
		return err
	}
	closeAttempt(*r, p.tx, n)
	return sec.saveRegistry(r, anchor)
}

// outputPrefixes returns an attempt's protected output prefixes as full blob names, sorted: a durable read's attempt
// directory, or a writer's attempt directory and its attempt directory under each table it writes.
func (s *Store) outputPrefixes(ctx context.Context, p *pinning, n model.AttemptID) ([]string, error) {
	if p.tx == "" {
		return nil, nil
	}
	rels := []string{attemptDir(p.tx, n)}
	if p.args.Kind == PinWriter {
		for _, id := range p.args.Plan.Sets.Writes.All() {
			rels = append(rels, tableAttemptDir(p.names[id], p.tx, n))
		}
	}
	prefixes := make([]string, 0, len(rels))
	for _, rel := range rels {
		name := s.layout.name(rel)
		if err := blobname.Name(strings.TrimSuffix(name, "/")); err != nil {
			return nil, errors.ErrInvalidArgument(ctx, fmt.Errorf("output prefix %q %w", name, err))
		}
		prefixes = append(prefixes, name)
	}
	slices.Sort(prefixes)
	return slices.Compact(prefixes), nil
}

// intentRecord builds an attempt's intent; the caller sets its registration and roots manifest.
func (s *Store) intentRecord(p *pinning, a *admission, n model.AttemptID, prefixes []string, now time.Time) *storage.IntentRecord {
	plan := p.args.Plan
	sum := sha256.Sum256(a.view.pointer.data)
	intent := &storage.IntentRecord{
		FormatVersion: recordFormat, TransactionId: string(p.tx), AttemptId: uint64(n),
		RequestDigest: p.identity.record.GetRequestDigest(), ExecutionMode: p.mode,
		Identity: &storage.Ref{Location: p.identity.ref.Location, Sha256: digestText(p.identity.ref.Digest)},
		Base:     s.snapshotRef(&a.view.view.Snapshot, a.view.digest), BaseEtag: string(a.view.view.ETag),
		BasePointerSha256: digestText(sum), RegistrationIncarnation: s.args.Incarnation,
		EffectiveReads: p.tableIDs(plan.Sets.Reads), EffectiveWrites: p.tableIDs(plan.Sets.Writes),
		ConstraintGraphSha256: digestText(plan.ConstraintGraph), OutputPrefixes: prefixes,
		AbsoluteDeadline: storedTime(p.deadline), CreatedAt: storedTime(now),
	}
	if t := p.args.Reservation; t != nil {
		intent.ReservationTicketId = proto.String(t.ID)
	}
	for id, d := range plan.Sets.Definitions.All() {
		intent.DefinitionDigests = append(intent.DefinitionDigests, &storage.DefinitionDigest{TableUuid: id.String(), Sha256: digestText(d)})
	}
	slices.SortFunc(intent.DefinitionDigests, func(x, y *storage.DefinitionDigest) int { return strings.Compare(x.GetTableUuid(), y.GetTableUuid()) })
	return intent
}

// tableIDs returns ids with their bound names, sorted by UUID.
func (p *pinning) tableIDs(ids immutable.Slice[model.TableID]) []*storage.TableID {
	out := make([]*storage.TableID, 0, ids.Len())
	for _, id := range ids.All() {
		name := p.names[id]
		out = append(out, &storage.TableID{
			Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}, TableUuid: id.String(),
		})
	}
	slices.SortFunc(out, func(x, y *storage.TableID) int { return strings.Compare(x.GetTableUuid(), y.GetTableUuid()) })
	return out
}

// Renew extends a live registration of this process within its original hard deadline. It succeeds only while the
// registration certainly has not expired and is exactly the one the handle names, and while no sweep tombstones a
// name under its output prefixes. Every registration live at a sweep's freeze is one of that sweep's roots, so a
// registration that has never expired cannot have its snapshot closure swept. An expired registration is never
// revived: the holder must stop its I/O and pin again. A cursor renewal refused by the limited dispatcher for
// insufficient release revisions is a permanent UnsupportedOperation; it does not release the existing registration.
func (s *Store) Renew(ctx context.Context, reg model.Registration) (_ model.Registration, err error) {
	if err := s.begin(ctx); err != nil {
		return model.Registration{}, err
	}
	defer s.end()
	if reg.Incarnation != s.args.Incarnation || reg.ID.IsZero() {
		return model.Registration{}, errors.ErrInvalidArgument(ctx, errors.New("registration is not one this process holds"))
	}

	sec, err := s.enter(ctx, false)
	if err != nil {
		return model.Registration{}, err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return model.Registration{}, err
	}
	g := r.find(reg.ID, s.args.Incarnation)
	if g != nil && !s.names(g, reg) {
		return model.Registration{}, errors.ErrInvalidArgument(ctx, errors.New("registration handle does not match the registered one"))
	}
	if g == nil || g.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE {
		return model.Registration{}, ended(ctx, reg)
	}
	if ok, err := sec.usable(g.GetExpiresAt().AsTime()); err != nil || !ok {
		if err != nil {
			return model.Registration{}, err
		}
		return model.Registration{}, ended(ctx, reg)
	}
	sets, err := s.tombstoned(sec.ctx, r.record.GetSweeps())
	if err != nil {
		return model.Registration{}, err
	}
	if name := buried(sets, nil, g.GetOutputPrefixes()); name != "" {
		return model.Registration{}, corrupt(ctx, "registration %s's protected output %s is tombstoned by a sweep", reg.ID, name)
	}
	expires, stop, err := sec.expiry(g.GetAbsoluteDeadline().AsTime())
	if err != nil {
		return model.Registration{}, err
	}
	g.ExpiresAt = storedTime(expires)
	cls := anchor
	if g.Kind == storage.RegistrationKind_REGISTRATION_KIND_READER {
		cls.renew = reg.ID
	}
	if err := sec.saveRegistry(&r, cls); err != nil {
		return model.Registration{}, err
	}
	reg.ExpiresAt = stop
	reg.StoredExpiry = g.ExpiresAt.AsTime()
	return reg, nil
}

// names reports whether a registry entry is exactly the registration reg names.
func (s *Store) names(g *storage.Registration, reg model.Registration) bool {
	attempt := g.GetAttempt()
	switch {
	case g.GetRootSnapshot().GetSnapshotId() != reg.Snapshot.String(),
		g.GetRootManifest().GetLocation() != reg.RootManifest.Location,
		g.GetRootManifest().GetSha256() != digestText(reg.RootManifest.Digest),
		!g.GetAbsoluteDeadline().AsTime().Equal(reg.Deadline),
		(attempt == nil) != (reg.Transaction == ""):
		return false
	case attempt == nil:
		return reg.Attempt == 0 && reg.Intent == (model.ObjectRef{})
	}
	return attempt.GetTransactionId() == string(reg.Transaction) && attempt.GetAttemptId() == uint64(reg.Attempt) &&
		attempt.GetIntent().GetLocation() == reg.Intent.Location && attempt.GetIntent().GetSha256() == digestText(reg.Intent.Digest)
}

// ended reports a registration that was released, closed or may have expired.
func ended(ctx context.Context, reg model.Registration) error {
	if reg.Transaction == "" {
		return errors.E(ctx, errors.CatQuery, errors.TypeCursorExpired,
			errors.Join(fmt.Errorf("cursor registration %s ended or may have expired", reg.ID), errors.ErrPermanent))
	}
	return lost(ctx, "registration %s of transaction %s attempt %d ended or may have expired", reg.ID, reg.Transaction, reg.Attempt)
}

// Release ends a registration of this process after its holder stopped every read, write and delivery it protects.
// A cursor's registration is closed; Cause must be nil. A transaction attempt that is already terminal only has its
// registration closed, once its retained evidence verifies; missing or mismatched evidence is a permanent
// CorruptMetadata that leaves the registration open. Otherwise Cause is required: a durable read fails with it, and a
// writer's attempt is fenced under a fresh current-pointer lease and resolved by the ancestry it finds, recording Cause
// if it did not publish. Releasing an ended registration again succeeds.
func (s *Store) Release(ctx context.Context, args ReleaseArgs) (err error) {
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()
	reg := args.Registration
	switch {
	case reg.Incarnation != s.args.Incarnation || reg.ID.IsZero():
		return errors.ErrInvalidArgument(ctx, errors.New("registration is not one this process holds"))
	case reg.Transaction == "" && args.Cause != nil:
		return errors.ErrInvalidArgument(ctx, errors.New("a cursor is released without a cause"))
	}
	if reg.Transaction == "" {
		return s.unregister(ctx, reg)
	}

	identity, err := s.identity(ctx, reg.Transaction)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("transaction %s has no durable identity", reg.Transaction))
		}
		return err
	}
	digest, err := digestOf(ctx, identity.record.GetRequestDigest())
	if err != nil {
		return err
	}
	mode := identity.record.GetExecutionMode()
	st, err := s.status(ctx, reg.Transaction, digest, mode)
	if err != nil {
		return err
	}
	a := st.get(reg.Attempt)
	switch {
	case a == nil:
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("transaction %s has no attempt %d", reg.Transaction, reg.Attempt))
	case terminal(a):
		if err := s.proven(ctx, st, a, identity); err != nil {
			return err
		}
		return s.unregister(ctx, reg)
	case a.GetExecution().GetRegistrationId() != reg.ID.String():
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("attempt %d of transaction %s is not admitted under registration %s",
			reg.Attempt, reg.Transaction, reg.ID))
	case args.Cause == nil:
		return errors.ErrInvalidArgument(ctx, errors.New("a nonterminal attempt is released with the cause it stopped"))
	}

	publication := mode == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
	sec, err := s.enter(ctx, publication)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return err
	}
	if g := r.find(reg.ID, s.args.Incarnation); g != nil && !s.names(g, reg) {
		return errors.ErrInvalidArgument(ctx, errors.New("registration handle does not match the registered one"))
	}
	if err := sec.resolve(r, reg.Transaction, reg.Attempt, args.Cause, !publication); err != nil {
		return err
	}
	return sec.saveRegistry(&r, anchor)
}

// unregister closes a registration in a gate-only section. A registration already gone was released or dropped.
func (s *Store) unregister(ctx context.Context, reg model.Registration) (err error) {
	sec, err := s.enter(ctx, false)
	if err != nil {
		return err
	}
	defer sec.finish(ctx, &err)
	r, err := sec.registry()
	if err != nil {
		return err
	}
	g := r.find(reg.ID, s.args.Incarnation)
	switch {
	case g == nil || g.GetState() == storage.RegistrationState_REGISTRATION_STATE_CLOSED:
		return nil
	case !s.names(g, reg):
		return errors.ErrInvalidArgument(ctx, errors.New("registration handle does not match the registered one"))
	}
	g.State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
	return sec.saveRegistry(&r, anchor)
}
