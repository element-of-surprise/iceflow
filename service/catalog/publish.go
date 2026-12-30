package catalog

import (
	"cmp"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"time"

	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// conflicting is the permanent conflict of an attempt that already holds other durable proposal bytes.
func conflicting(ctx context.Context, format string, args ...any) error {
	return errors.E(ctx, errors.CatConflict, errors.TypeAlreadyExists, errors.Join(fmt.Errorf(format, args...), errors.ErrPermanent))
}

// beneath reports whether name lies strictly beneath one of an attempt's table output prefixes, never its control
// prefix.
func beneath(prefixes []string, control, name string) bool {
	return slices.ContainsFunc(prefixes, func(p string) bool {
		return p != control && len(name) > len(p) && strings.HasPrefix(name, p)
	})
}

func sameTableIDs(x, y []*storage.TableID) bool {
	return slices.EqualFunc(x, y, func(a, b *storage.TableID) bool { return proto.Equal(a, b) })
}

// sameStoredRef reports whether a stored reference names exactly ref's location and SHA-256.
func sameStoredRef(r *storage.Ref, ref model.ObjectRef) bool {
	return r != nil && r.GetLocation() == ref.Location && r.GetSha256() == digestText(ref.Digest)
}

// image is a catalog state in its stored form: its tables by name and its namespace create grants, sorted.
type image struct {
	tables map[model.TableName]*storage.CatalogTable
	grants []*storage.NamespaceGrant
}

func imageOf(ctx context.Context, tables immutable.Map[model.TableName, model.ImTable], grants immutable.Slice[model.NamespaceGrant]) (image, error) {
	b := &budget{ctx: ctx}
	im := image{tables: make(map[model.TableName]*storage.CatalogTable, tables.Len())}
	for _, g := range grants.All() {
		if b.step(1); b.err != nil {
			return image{}, b.err
		}
		im.grants = append(im.grants, &storage.NamespaceGrant{Namespace: g.Namespace, Principal: storedPrincipal(g.Principal)})
	}
	slices.SortFunc(im.grants, compareNamespaceGrants)
	for name, t := range tables.All() {
		stored, err := storedTable(b, name, &t)
		if err != nil {
			return image{}, fmt.Errorf("table %s: %w", t.GetID(), err)
		}
		im.tables[name] = stored
	}
	return im, nil
}

// editTable replaces an existing table with a private copy in an independently owned table map.
func (im image) editTable(name model.TableName) *storage.CatalogTable {
	t := proto.CloneOf(im.tables[name])
	im.tables[name] = t
	return t
}

// body returns independent copies of the grants and tables for retains, which clears table owners while comparing.
// It preserves grant order and sorts tables by namespace and name.
func (im image) body() *storage.SnapshotBody {
	body := &storage.SnapshotBody{
		NamespaceCreateGrants: make([]*storage.NamespaceGrant, 0, len(im.grants)),
		Tables:                make([]*storage.CatalogTable, 0, len(im.tables)),
	}
	for _, g := range im.grants {
		body.NamespaceCreateGrants = append(body.NamespaceCreateGrants, proto.CloneOf(g))
	}
	for _, t := range im.tables {
		body.Tables = append(body.Tables, proto.CloneOf(t))
	}
	slices.SortFunc(body.Tables, compareTables)
	return body
}

// byUUID returns the image's table whose stored UUID is id, and its name.
func (im image) byUUID(id string) (model.TableName, *storage.CatalogTable, bool) {
	for name, t := range im.tables {
		if t.GetTableUuid() == id {
			return name, t, true
		}
	}
	return model.TableName{}, nil, false
}

// expect requires the candidate image now to be exactly want, the base image with what a command authorizes applied.
func expect(ctx context.Context, what string, want, now image) error {
	if !slices.EqualFunc(want.grants, now.grants, func(x, y *storage.NamespaceGrant) bool { return proto.Equal(x, y) }) {
		return candidateInvalid(ctx, "candidate changes namespace create grants %s does not authorize", what)
	}
	// Report the same first mismatch regardless of map iteration order, without sorting the entire catalog.
	var first model.TableName
	var mismatch bool
	record := func(name model.TableName) {
		if !mismatch || cmp.Or(strings.Compare(name.Namespace(), first.Namespace()), strings.Compare(name.Name(), first.Name())) < 0 {
			first, mismatch = name, true
		}
	}
	for name, w := range want.tables {
		if c, ok := now.tables[name]; !ok || !proto.Equal(w, c) {
			record(name)
		}
	}
	for name := range now.tables {
		if _, ok := want.tables[name]; !ok {
			record(name)
		}
	}
	if !mismatch {
		return nil
	}
	w, kept := want.tables[first]
	if !kept {
		return candidateInvalid(ctx, "candidate creates table %s.%s, which %s does not authorize", first.Namespace(), first.Name(), what)
	}
	if _, ok := now.tables[first]; !ok {
		return candidateInvalid(ctx, "candidate drops table %s, which %s does not authorize", w.GetTableUuid(), what)
	}
	return candidateInvalid(ctx, "candidate changes table %s beyond what %s authorizes", w.GetTableUuid(), what)
}

func candidateInvalid(ctx context.Context, format string, a ...any) error {
	return errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
}

// inputError reclassifies the stored corruption of a caller-named input as the caller's invalid argument. Any other
// failure, such as an unavailable read or a cancellation, keeps its classification.
func inputError(ctx context.Context, err error) error {
	if kindOf(err) != errors.TypeCorruptMetadata {
		return err
	}
	return errors.ErrInvalidArgument(ctx, fmt.Errorf("%v", err))
}

// storedGrants is a table ACL in its stored form, sorted.
func storedGrants(grants []*pb.Grant) []*pb.Grant {
	stored := make([]*pb.Grant, 0, len(grants))
	for _, g := range grants {
		stored = append(stored, &pb.Grant{Principal: wirePrincipal(g.GetPrincipal()), Permission: g.GetPermission()})
	}
	slices.SortFunc(stored, compareGrants)
	return stored
}

// wirePrincipal is a request's principal in its stored form.
func wirePrincipal(p *pb.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.GetProvider(), TenantId: p.GetTenantId(), SubjectId: p.GetSubjectId()}
}

func wirePrincipals(principals []*pb.Principal) []*pb.Principal {
	stored := make([]*pb.Principal, 0, len(principals))
	for _, p := range principals {
		stored = append(stored, wirePrincipal(p))
	}
	slices.SortFunc(stored, comparePrincipals)
	return stored
}

// checkCandidate requires a candidate catalog state to be its base changed exactly as the attempt's command
// authorizes, and returns a recovery's authorization, whose validity window must hold whenever it is published:
//
//   - An Execute changes only its effective writes. A written table keeps its name, UUID, owner and grants and may
//     change its metadata, constraints and constraint indexes. A DropTable may drop a written table. A CreateTable
//     creates a written table under its bound name, with a UUID no base table has, exactly the ACL the CreateTable
//     supplies, its explicit initial ACL or, for a command recorded before that existed, its deprecated ACL, and no
//     restore or reference grants. The constraints of written and created tables are bound not here
//     but by checkValidation, to the admitted plan's definition digests and constraint graph.
//   - A ReplaceGrants replaces exactly the grant set it names with exactly the requested grants.
//   - A ReassignOwners gives each listed table a new owner in the base's generation at a higher epoch.
//   - A Compact or an Expire may change only its target's metadata and constraint indexes, and only if it writes that
//     target.
//   - Membership commands publish their base unchanged.
//   - Only a RecoverGeneration publishes another cluster generation, exactly as checkRecovery requires.
//
// Everything else, including namespace create grants, is the base's. A candidate that cannot be stored is invalid; a
// base that cannot is corrupt.
func (s *Store) checkCandidate(ctx context.Context, cmd model.FrozenCommand, intent *storage.IntentRecord, base model.ImCatalogSnapshot, baseRef model.ObjectRef, cand CatalogState) (*recovering, error) {
	was, err := imageOf(ctx, base.GetTables(), base.GetCreateGrants())
	if err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("base snapshot %s: %w", base.GetID(), err))
	}
	now, err := imageOf(ctx, cand.Tables, cand.CreateGrants)
	if err != nil {
		return nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, fmt.Errorf("candidate: %w", err))
	}
	c := cmd.Command()
	if c.Type() == model.CommandTypeRecoverGeneration {
		return s.checkRecovery(ctx, c.RecoverGeneration(), base, baseRef, cand, was, now)
	}
	if cand.Generation != base.GetGeneration() || !sameRef(cand.GenerationProof, base.GetGenerationProof()) {
		return nil, candidateInvalid(ctx, "only a recovery may change the cluster generation of base snapshot %s", base.GetID())
	}
	// The images and the intent's effective writes are all stored text, so writes is keyed by stored table UUID.
	writes := make(map[string]*storage.TableID, len(intent.GetEffectiveWrites()))
	for _, w := range intent.GetEffectiveWrites() {
		writes[w.GetTableUuid()] = w
	}
	switch c.Type() {
	case model.CommandTypeRequest:
		return nil, checkRequest(ctx, c.Request().Wire(), writes, was, now)
	case model.CommandTypeReplaceGrants:
		return nil, checkGrants(ctx, c.ReplaceGrants().Wire().GetGrants(), was, now)
	case model.CommandTypeAddMember, model.CommandTypeDrainMember, model.CommandTypeRemoveMember:
		return nil, expect(ctx, "a membership command", was, now)
	case model.CommandTypeReassignOwners:
		return nil, checkReassign(ctx, c.ReassignOwners().Tables(), base.GetGeneration(), was, now)
	case model.CommandTypeCompact:
		return nil, checkMaintenance(ctx, "a compaction", c.Compact().Table(), writes, was, now)
	case model.CommandTypeExpire:
		return nil, checkMaintenance(ctx, "an expiry", c.Expire().Table(), writes, was, now)
	}
	return nil, candidateInvalid(ctx, "a %s command cannot publish a catalog change", cmd.Kind())
}

// checkRequest requires an Execute's candidate to change only its effective writes, as checkCandidate describes.
func checkRequest(ctx context.Context, req *pb.ExecuteTransactionRequest, writes map[string]*storage.TableID, was, now image) error {
	creates, drops := map[model.TableName]*pb.CreateTable{}, map[model.TableName]bool{}
	for _, op := range req.GetOperations() {
		switch {
		case op.GetCreate() != nil:
			t := op.GetCreate().GetTable()
			creates[model.NewTableName(t.GetNamespace(), t.GetName())] = op.GetCreate()
		case op.GetDrop() != nil:
			t := op.GetDrop().GetTable()
			drops[model.NewTableName(t.GetNamespace(), t.GetName())] = true
		}
	}
	want := image{tables: make(map[model.TableName]*storage.CatalogTable, len(now.tables)), grants: was.grants}
	for name, t := range was.tables {
		_, written := writes[t.GetTableUuid()]
		c, kept := now.tables[name]
		switch {
		case !kept && (!written || !drops[name]):
			return candidateInvalid(ctx, "candidate drops table %s, which is not an effective write a DropTable names", t.GetTableUuid())
		case !kept:
			continue
		case c.GetTableUuid() != t.GetTableUuid():
			return candidateInvalid(ctx, "candidate table %s.%s has UUID %s, not its base UUID %s", name.Namespace(), name.Name(), c.GetTableUuid(), t.GetTableUuid())
		}
		w := t
		if written {
			w = proto.CloneOf(t)
			w.MetadataLocation, w.MetadataSha256 = c.GetMetadataLocation(), c.GetMetadataSha256()
			w.Constraints, w.ConstraintIndexes = c.GetConstraints(), c.GetConstraintIndexes()
		}
		want.tables[name] = w
	}
	for name, c := range now.tables {
		if _, ok := was.tables[name]; ok {
			continue
		}
		id := c.GetTableUuid()
		create := creates[name]
		w, written := writes[id]
		if _, _, ok := was.byUUID(id); ok {
			return candidateInvalid(ctx, "candidate table %s.%s renames base table %s", name.Namespace(), name.Name(), id)
		}
		if !written || w.GetTable().GetNamespace() != name.Namespace() || w.GetTable().GetName() != name.Name() || create == nil {
			return candidateInvalid(ctx, "candidate table %s.%s is not a CreateTable of an effective write", name.Namespace(), name.Name())
		}
		x := proto.Clone(c).(*storage.CatalogTable)
		acl := create.GetAcl()
		if create.GetInitialAcl() != nil {
			acl = create.GetInitialAcl().GetGrants()
		}
		x.Acl, x.RestoreGrants, x.ReferenceGrants = storedGrants(acl), nil, nil
		want.tables[name] = x
	}
	return expect(ctx, "the request", want, now)
}

// checkGrants requires a ReplaceGrants candidate to be its base with exactly the named grant set replaced by the
// requested grants. A table's grant set names a base table.
func checkGrants(ctx context.Context, set *admin.GrantSet, was, now image) error {
	want := was
	table := func(t *pb.TableIdentifier) (*storage.CatalogTable, error) {
		name := model.NewTableName(t.GetNamespace(), t.GetName())
		if _, ok := was.tables[name]; !ok {
			return nil, candidateInvalid(ctx, "grant replacement names table %s.%s, which its base does not have", t.GetNamespace(), t.GetName())
		}
		want.tables = maps.Clone(was.tables)
		return want.editTable(name), nil
	}
	switch v := set.GetGrants().(type) {
	case *admin.GrantSet_TableAcl:
		x, err := table(v.TableAcl.GetTable())
		if err != nil {
			return err
		}
		x.Acl = storedGrants(v.TableAcl.GetGrants())
	case *admin.GrantSet_TableRestore:
		x, err := table(v.TableRestore.GetTable())
		if err != nil {
			return err
		}
		x.RestoreGrants = wirePrincipals(v.TableRestore.GetPrincipals())
	case *admin.GrantSet_TableReferences:
		x, err := table(v.TableReferences.GetTable())
		if err != nil {
			return err
		}
		x.ReferenceGrants = wirePrincipals(v.TableReferences.GetPrincipals())
	case *admin.GrantSet_NamespaceCreate:
		ns := v.NamespaceCreate.GetNamespace()
		want.grants = slices.DeleteFunc(slices.Clone(was.grants), func(g *storage.NamespaceGrant) bool { return g.GetNamespace() == ns })
		for _, p := range v.NamespaceCreate.GetPrincipals() {
			want.grants = append(want.grants, &storage.NamespaceGrant{Namespace: ns, Principal: wirePrincipal(p)})
		}
		slices.SortFunc(want.grants, compareNamespaceGrants)
	default:
		return candidateInvalid(ctx, "grant replacement names no grant set")
	}
	return expect(ctx, "the grant replacement", want, now)
}

// checkReassign requires a ReassignOwners candidate to be its base with each listed table, which the base has, owned
// by an owner in generation gen at a higher epoch.
func checkReassign(ctx context.Context, ids immutable.Slice[model.TableID], gen model.GenerationID, was, now image) error {
	want := image{tables: maps.Clone(was.tables), grants: was.grants}
	for _, id := range ids.All() {
		name, x, ok := want.byUUID(id.String())
		if !ok {
			return candidateInvalid(ctx, "owner reassignment names table %s, which its base does not have", id)
		}
		c, ok := now.tables[name]
		if !ok || c.GetTableUuid() != id.String() {
			continue
		}
		switch o := c.GetOwner(); {
		case o.GetGeneration() != gen.String():
			return candidateInvalid(ctx, "candidate reassigns table %s to an owner in generation %s, not %s", id, o.GetGeneration(), gen)
		case o.GetEpoch() <= x.GetOwner().GetEpoch():
			return candidateInvalid(ctx, "candidate does not increase reassigned table %s's epoch %d", id, x.GetOwner().GetEpoch())
		}
		want.editTable(name).Owner = c.GetOwner()
	}
	return expect(ctx, "the owner reassignment", want, now)
}

// checkMaintenance requires a Compact or Expire candidate to be its base with at most its target's metadata and
// constraint indexes changed, which requires the target, a base table, to be an effective write.
func checkMaintenance(ctx context.Context, what string, id model.TableID, writes map[string]*storage.TableID, was, now image) error {
	want := was
	name, _, ok := was.byUUID(id.String())
	if !ok {
		return candidateInvalid(ctx, "%s names table %s, which its base does not have", what, id)
	}
	if c, ok := now.tables[name]; ok && writes[id.String()] != nil && c.GetTableUuid() == id.String() {
		want.tables = maps.Clone(was.tables)
		x := want.editTable(name)
		x.MetadataLocation, x.MetadataSha256, x.ConstraintIndexes = c.GetMetadataLocation(), c.GetMetadataSha256(), c.GetConstraintIndexes()
	}
	return expect(ctx, what, want, now)
}

// recovering is a validated recovery's signed authorization and the response timing of a fresh read of it.
type recovering struct {
	body   *storage.AuthorizationBody
	timing blob.Time
}

// within requires the recovery authorization's validity window to certainly hold over b: b starts strictly after
// its start and ends strictly before its end. A nil recovering, which is no recovery, always holds.
func (r *recovering) within(ctx context.Context, b serverInterval) error {
	if r == nil || b.Lo.After(r.body.GetNotBefore().AsTime()) && b.Hi.Before(r.body.GetExpiresAt().AsTime()) {
		return nil
	}
	return errors.E(ctx, errors.CatCatalog, errors.TypePreconditionFailed, errors.Join(
		fmt.Errorf("now is not certainly within recovery authorization %s's validity window", r.body.GetAuthorizationId()),
		errors.ErrPermanent))
}

// recoverable requires a recovery's authorization window to certainly hold now, by the server time its fresh read
// calibrates.
func (s *Store) recoverable(ctx context.Context, r *recovering) error {
	if r == nil {
		return nil
	}
	proof, err := s.timeProof(ctx, r.timing)
	if err != nil {
		return err
	}
	b, err := proof.bounds(s.clock.now())
	if err != nil {
		return unavailable(ctx, "catalog server time is uncertain: %w", err)
	}
	return r.within(ctx, b)
}

// recovers requires a recovery's authorization window to certainly hold by the section's server time.
func (sec *section) recovers(r *recovering) error {
	if r == nil {
		return nil
	}
	b, err := sec.proof.bounds(sec.s.clock.now())
	if err != nil {
		return sec.timeError(err)
	}
	return r.within(sec.ctx, b)
}

// checkRecovery requires a RecoverGeneration's candidate to publish the successor generation its command's
// authorization authorizes as the recovery of base's generation. The candidate's generation record is verified with
// its signed authorization, which must be the command's; its predecessor must be base's generation, record and
// activation; and the candidate must be base with every table owned exactly as the record assigns it at a higher
// epoch, and nothing else changed. The authorization's validity window is left to the caller: a historical expiry
// never invalidates a published generation, but a recovery publishes only within it.
func (s *Store) checkRecovery(ctx context.Context, r model.RecoverGeneration, base model.ImCatalogSnapshot, baseRef model.ObjectRef, cand CatalogState, was, now image) (*recovering, error) {
	gen := cand.Generation
	if gen == base.GetGeneration() {
		return nil, candidateInvalid(ctx, "a recovery must publish a new cluster generation, not base snapshot %s's generation %s", base.GetID(), gen)
	}
	record, err := s.generation(ctx, gen, cand.GenerationProof)
	if err != nil {
		return nil, inputError(ctx, err)
	}
	if record.genesis() {
		return nil, candidateInvalid(ctx, "generation %s is not a recovery generation", gen)
	}
	authRef, pred := record.authorization, record.predecessor
	switch {
	case !sameRef(authRef, r.Authorization()):
		return nil, candidateInvalid(ctx, "generation %s is authorized by %s, not the recovery's authorization %s", gen, authRef.Location, r.Authorization().Location)
	case pred.generation != base.GetGeneration() || !sameRef(pred.record, base.GetGenerationProof()):
		return nil, candidateInvalid(ctx, "generation %s does not recover base snapshot %s's generation %s", gen, base.GetID(), base.GetGeneration())
	}
	activation, err := s.activationOf(ctx, base, baseRef)
	if err != nil {
		return nil, err
	}
	if pred.activation != activation {
		return nil, candidateInvalid(ctx, "generation %s's predecessor activation is not generation %s's activation %s", gen, base.GetGeneration(), activation.id)
	}
	if err := retains(ctx, was.body(), now.body(), record); err != nil {
		return nil, inputError(ctx, err)
	}
	auth := &storage.AuthorizationRecord{}
	obj, err := s.readRefRecord(ctx, "recovery authorization", authRef, "", auth)
	if err != nil {
		return nil, inputError(ctx, err)
	}
	return &recovering{body: auth.GetBody(), timing: obj.timing}, nil
}

// activationOf returns the reference of the snapshot that activated base's generation, authenticating base's ancestry
// back to the last head this Store verified. A base behind that head is no longer current, so it cannot be recovered.
func (s *Store) activationOf(ctx context.Context, base model.ImCatalogSnapshot, ref model.ObjectRef) (activationRef, error) {
	s.mu.Lock()
	cached := s.chain
	s.mu.Unlock()
	if cached.valid && cached.sequence > base.GetSequence() {
		return activationRef{}, lost(ctx, "base snapshot %s of a recovery is no longer current", base.GetID())
	}
	head, err := s.authenticate(ctx, cached, base, ref.Digest)
	if err != nil {
		return activationRef{}, err
	}
	return head.activation, nil
}

// checkValidation reads the attempt's validation receipt and requires it to cover exactly the change from base to
// tables: the attempt, request and base; both table-state digests; the intent's constraint graph, which must be the
// candidate's; the intent's effective sets; every changed table, with exactly its base and candidate images; and an
// index-only change in index mode. Each planned definition digest must be the candidate's constraint set for a table
// the candidate keeps.
//
// The intent's constraint graph and definition digests are those of the plan its attempt was admitted with, so this
// binds every candidate constraint, including its ID, to that plan. What the command's ordered DDL defines, and the
// constraint IDs it allocates, is the trusted planner's prediction in that plan; the catalog does not recompile the
// DDL.
func (s *Store) checkValidation(ctx context.Context, intent *storage.IntentRecord, base model.ImCatalogSnapshot,
	tables immutable.Map[model.TableName, model.ImTable], ref model.ObjectRef) error {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(intent.GetAttemptId())
	v := &storage.ValidationRecord{}
	if _, err := s.readRefRecord(ctx, "validation receipt", ref, validationName(tx, n), v); err != nil {
		return err
	}
	invalid := func(format string, a ...any) error {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("validation receipt of attempt %d of transaction %s "+format, append([]any{n, tx}, a...)...))
	}
	before, err := statesOf(ctx, base.GetTables())
	if err != nil {
		return codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("base snapshot %s: %w", base.GetID(), err))
	}
	after, err := statesOf(ctx, tables)
	if err != nil {
		return codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, fmt.Errorf("candidate: %w", err))
	}
	switch {
	case v.GetTransactionId() != string(tx) || v.GetAttemptId() != uint64(n) || v.GetRequestDigest() != intent.GetRequestDigest():
		return invalid("is for another attempt or request")
	case !proto.Equal(v.GetBase(), intent.GetBase()):
		return invalid("is not of the attempt's base")
	case v.GetBaseTableStateSha256() != digestText(before.state):
		return invalid("does not bind the base table state")
	case v.GetFinalTableStateSha256() != digestText(after.state):
		return invalid("does not bind the candidate table state")
	case v.GetConstraintGraphSha256() != intent.GetConstraintGraphSha256() || v.GetConstraintGraphSha256() != digestText(after.graph):
		return invalid("does not bind the planned constraint graph, or it is not the candidate's")
	case !sameTableIDs(v.GetEffectiveReads(), intent.GetEffectiveReads()) || !sameTableIDs(v.GetEffectiveWrites(), intent.GetEffectiveWrites()):
		return invalid("does not bind the attempt's effective sets")
	}
	for _, d := range intent.GetDefinitionDigests() {
		id, err := storedID[model.TableID](ctx, "definition digest table UUID", d.GetTableUuid())
		if err != nil {
			return err
		}
		if got, ok := after.constraints[id]; ok && digestText(got) != d.GetSha256() {
			return invalid("finds table %s's constraint set is not its planned definition digest", id)
		}
	}
	listed := make(map[model.TableID]*storage.ValidatedTable, len(v.GetValidatedTables()))
	for _, vt := range v.GetValidatedTables() {
		id, err := storedID[model.TableID](ctx, "validated table UUID", vt.GetTableUuid())
		if err != nil {
			return err
		}
		listed[id] = vt
		if !proto.Equal(vt.GetBefore(), before.tables[id]) || !proto.Equal(vt.GetAfter(), after.tables[id]) {
			return invalid("has images of table %s that are not its base and candidate states", id)
		}
	}
	index := v.GetMode() == storage.ValidationMode_VALIDATION_MODE_INDEX
	for _, states := range []map[model.TableID]*storage.TableState{before.tables, after.tables} {
		for id := range states {
			x, y := before.tables[id], after.tables[id]
			if proto.Equal(x, y) {
				continue
			}
			if listed[id] == nil {
				return invalid("does not cover changed table %s", id)
			}
			if index && (x == nil || y == nil || !proto.Equal(x.GetMetadata(), y.GetMetadata()) || x.GetConstraintsSha256() != y.GetConstraintsSha256()) {
				return invalid("is in index mode but table %s changes more than its index descriptors", id)
			}
		}
	}
	return nil
}

// tableOutput reports whether rel names a managed file of role under an admitted table output prefix.
func (s *Store) tableOutput(prefixes []string, control, rel string, role storage.ObjectRole) bool {
	got, ok := managedRole(rel)
	return ok && got == role && beneath(prefixes, control, s.layout.name(rel))
}

// checkInventory reads the attempt's inventory and requires every object it lists to have the managed name of its
// role strictly beneath one of the attempt's table output prefixes. Only after every name passes, read one
// upload intent per listed object and require its transaction, attempt and entire descriptor to match. No output
// payload is read. An empty inventory reads no upload intent; this neither lists orphan intents nor proves that
// every object created by the attempt is present.
func (s *Store) checkInventory(ctx context.Context, intent *storage.IntentRecord, ref model.ObjectRef) error {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(intent.GetAttemptId())
	inventory := &storage.InventoryRecord{}
	if _, err := s.readRefRecord(ctx, "inventory", ref, inventoryName(tx, n), inventory); err != nil {
		return err
	}
	err := s.checkInventoryObjects(ctx, intent, inventory)
	if kindOf(err) == errors.TypeNotFound {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("stored inventory lists an object without a durable upload intent: %w", err))
	}
	return err
}

// checkInventoryObjects compares an already decoded inventory to its attempt and individual durable upload
// intents. It validates every name and role before reading the first individual intent and reads no payloads.
// NotFound identifies a missing individual declaration; its caller distinguishes observation from publication.
func (s *Store) checkInventoryObjects(ctx context.Context, intent *storage.IntentRecord, inventory *storage.InventoryRecord) error {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(intent.GetAttemptId())
	if inventory.GetTransactionId() != string(tx) || inventory.GetAttemptId() != uint64(n) {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("inventory of attempt %d of transaction %s is for another attempt", n, tx))
	}
	control := s.layout.name(attemptDir(tx, n))
	for _, o := range inventory.GetObjects() {
		if err := ctx.Err(); err != nil {
			return contextError(ctx, err)
		}
		rel, ok := s.layout.relative(o.GetLocation())
		if !ok || !s.tableOutput(intent.GetOutputPrefixes(), control, rel, o.GetRole()) {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("inventoried object %s is not a managed %s output of attempt %d of transaction %s",
				o.GetLocation(), o.GetRole(), n, tx))
		}
	}
	for _, o := range inventory.GetObjects() {
		if err := ctx.Err(); err != nil {
			return contextError(ctx, err)
		}
		path := uploadName(tx, n, o.GetLocation())
		upload := &storage.UploadIntentRecord{}
		if _, err := s.readRecord(ctx, path, upload); err != nil {
			return err
		}
		if upload.GetTransactionId() != string(tx) || upload.GetAttemptId() != uint64(n) || upload.GetObject().GetLocation() != o.GetLocation() {
			return corrupt(ctx, "upload intent at %s does not bind its attempt and location", path)
		}
		if !proto.Equal(upload.GetObject(), o) {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("inventoried object %s differs from its upload intent", o.GetLocation()))
		}
	}
	return nil
}

// resultPayload builds an attempt's result payload, which may hold at most ResultRows rows and encode to at most
// ResultBytes bytes, and returns it with the exact bytes Prepare or CompleteRead writes. A larger result is a
// permanent ResourceExhausted error. It checks every batch's row count and framed encoded size against the
// remaining budgets before copying any batch, counting repeated occurrences separately.
func (s *Store) resultPayload(ctx context.Context, tx model.TransactionID, n model.AttemptID, request string,
	results immutable.Slice[model.Batch]) (*storage.ResultPayload, []byte, error) {
	tooLarge := func(format string, a ...any) (*storage.ResultPayload, []byte, error) {
		return nil, nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(fmt.Errorf(format, a...), errors.ErrPermanent))
	}
	payload := &storage.ResultPayload{FormatVersion: recordFormat, TransactionId: string(tx), AttemptId: uint64(n), RequestDigest: request}
	rows := s.args.ResultRows
	room := min(s.args.ResultBytes, int64(maxRecordBytes)) - int64(proto.Size(payload))
	if room < 0 {
		return tooLarge("result header exceeds the payload limit for attempt %d of transaction %s", n, tx)
	}
	for _, b := range results.All() {
		if err := ctx.Err(); err != nil {
			return nil, nil, contextError(ctx, err)
		}
		if b == (model.Batch{}) {
			return nil, nil, errors.ErrInvalidArgument(ctx, errors.New("result batch is not frozen"))
		}
		if rows -= int64(b.NumRows()); rows < 0 {
			return tooLarge("result of attempt %d of transaction %s has more than %d rows", n, tx, s.args.ResultRows)
		}
		// Each occurrence of ResultPayload.results (field 5) owns its own tag and length prefix.
		if room -= wireChild(5, int64(b.EncodedBytes())); room < 0 {
			return tooLarge("result payload of attempt %d of transaction %s exceeds its byte limit", n, tx)
		}
	}
	for _, b := range results.All() {
		payload.Results = append(payload.Results, b.Wire())
	}
	data, err := encodeRecord(ctx, payload)
	if err != nil {
		return nil, nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, fmt.Errorf("result payload: %w", err))
	}
	return payload, data, nil
}

// baseOf reads the base snapshot an attempt's intent names.
func (s *Store) baseOf(ctx context.Context, intent *storage.IntentRecord) (model.ImCatalogSnapshot, model.ObjectRef, error) {
	ref, err := snapshotRefOf(ctx, intent.GetBase())
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	id, err := storedID[model.SnapshotID](ctx, "intent base snapshot ID", intent.GetBase().GetSnapshotId())
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	base, err := s.readSnapshot(ctx, "base snapshot", id, ref)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	if base.GetSequence() != intent.GetBase().GetSequence() || base.GetSequence() == math.MaxUint64 {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, corrupt(ctx, "base snapshot %s is not at its intent's sequence, or has no successor", base.GetID())
	}
	return base, ref, nil
}

// restoreRoots reads the roots manifest of an attempt's intent, which must protect the intent's base and output
// prefixes, and returns its other snapshots, sorted, with their references in the same order.
func (s *Store) restoreRoots(ctx context.Context, intent *storage.IntentRecord) ([]model.SnapshotID, []*storage.SnapshotRef, error) {
	ref, err := storageRef(ctx, intent.GetRootManifest())
	if err != nil {
		return nil, nil, err
	}
	roots := &storage.RootsRecord{}
	if _, err := s.readRefRecord(ctx, "roots manifest", ref, rootsName(intent.GetRootManifest().GetSha256()), roots); err != nil {
		return nil, nil, err
	}
	var ids []model.SnapshotID
	var refs []*storage.SnapshotRef
	based := false
	for _, r := range roots.GetSnapshots() {
		if r.GetSnapshotId() != intent.GetBase().GetSnapshotId() {
			id, err := storedID[model.SnapshotID](ctx, "restore root snapshot ID", r.GetSnapshotId())
			if err != nil {
				return nil, nil, err
			}
			ids, refs = append(ids, id), append(refs, r)
			continue
		}
		based = proto.Equal(r, intent.GetBase())
	}
	if !based || !slices.Equal(roots.GetOutputPrefixes(), intent.GetOutputPrefixes()) {
		return nil, nil, corrupt(ctx, "roots manifest of attempt %d of transaction %s does not protect its base and output prefixes",
			intent.GetAttemptId(), intent.GetTransactionId())
	}
	return ids, refs, nil
}

// restoreSources reads the restore root snapshots ids that a roots manifest protects at refs, in the same order. Each
// must be the snapshot its reference's digest names.
func (s *Store) restoreSources(ctx context.Context, ids []model.SnapshotID, refs []*storage.SnapshotRef) ([]model.ImCatalogSnapshot, error) {
	sources := make([]model.ImCatalogSnapshot, len(ids))
	for i, id := range ids {
		ref, err := snapshotRefOf(ctx, refs[i])
		if err != nil {
			return nil, err
		}
		if sources[i], err = s.readSnapshot(ctx, "restore root snapshot", id, ref); err != nil {
			return nil, err
		}
	}
	return sources, nil
}

// admittedPlan requires plan to be exactly the plan the attempt's intent admitted on base: its bindings check against
// base, its effective sets with their bound names, definition digests, constraint graph and output prefixes are the
// intent's, and its restore roots are the roots manifest's snapshots other than the base.
func (s *Store) admittedPlan(ctx context.Context, intent *storage.IntentRecord, plan ExecutionPlan, base model.ImCatalogSnapshot) error {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(intent.GetAttemptId())
	invalid := func() error {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("plan is not the one attempt %d of transaction %s was admitted with", n, tx))
	}
	if err := checkPlan(ctx, plan, base, tablesByID(base), storage.ExecutionMode_EXECUTION_MODE_PUBLICATION); err != nil {
		return err
	}
	p := pinning{args: PinArgs{Kind: PinWriter, Plan: &plan}, tx: tx, names: make(map[model.TableID]model.TableName, plan.Bindings.Len())}
	for name, id := range plan.Bindings.All() {
		if _, ok := p.names[id]; ok {
			return invalid()
		}
		p.names[id] = name
	}
	prefixes, err := s.outputPrefixes(ctx, &p, n)
	if err != nil {
		return err
	}
	var defs []*storage.DefinitionDigest
	for id, d := range plan.Sets.Definitions.All() {
		defs = append(defs, &storage.DefinitionDigest{TableUuid: id.String(), Sha256: digestText(d)})
	}
	slices.SortFunc(defs, func(x, y *storage.DefinitionDigest) int { return strings.Compare(x.GetTableUuid(), y.GetTableUuid()) })
	if !sameTableIDs(p.tableIDs(plan.Sets.Reads), intent.GetEffectiveReads()) || !sameTableIDs(p.tableIDs(plan.Sets.Writes), intent.GetEffectiveWrites()) ||
		digestText(plan.ConstraintGraph) != intent.GetConstraintGraphSha256() || !slices.Equal(prefixes, intent.GetOutputPrefixes()) ||
		!slices.EqualFunc(defs, intent.GetDefinitionDigests(), func(x, y *storage.DefinitionDigest) bool { return proto.Equal(x, y) }) {
		return invalid()
	}
	roots, _, err := s.restoreRoots(ctx, intent)
	if err != nil {
		return err
	}
	want := plan.RestoreRoots.Copy()
	slices.SortFunc(want, model.SnapshotID.Compare)
	if !slices.Equal(roots, want) {
		return invalid()
	}
	return nil
}

// candidateSnapshot is an attempt's native candidate snapshot without its proposal digest: the base's child at the
// next sequence, holding the candidate tables and create grants under the candidate's generation, which checkCandidate
// requires to be the base's unless the attempt is a validated recovery.
func candidateSnapshot(intent *storage.IntentRecord, request model.Digest, base model.ImCatalogSnapshot, baseRef model.ObjectRef,
	cand CatalogState, id model.SnapshotID, at time.Time) model.CatalogSnapshot {
	tables := make(map[model.TableName]model.ImTable, cand.Tables.Len())
	for name, t := range cand.Tables.All() {
		tables[name] = t
	}
	return model.CatalogSnapshot{
		Version: snapshotFormat, ID: id, ParentID: base.GetID(), Parent: model.ObjectRef{Location: baseRef.Location, Digest: baseRef.Digest},
		Sequence: base.GetSequence() + 1, CommittedAt: at, Transaction: model.TransactionID(intent.GetTransactionId()),
		Attempt: model.AttemptID(intent.GetAttemptId()), RequestDigest: request, Generation: cand.Generation,
		GenerationProof: model.ObjectRef{Location: cand.GenerationProof.Location, Digest: cand.GenerationProof.Digest}, CreateGrants: cand.CreateGrants.Copy(),
		Tables: tables,
	}
}

// proposalPreimage builds the preimage of a proposal of snapshot, with its result and validation receipt, under a
// publication lease ID.
func (s *Store) proposalPreimage(ctx context.Context, snapshot *model.ImCatalogSnapshot, result, validation model.ObjectRef, lease string) (*storage.ProposalPreimage, error) {
	record, err := snapshotRecord(&budget{ctx: ctx}, snapshot)
	if err != nil {
		return nil, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, fmt.Errorf("candidate snapshot: %w", err))
	}
	id := snapshot.GetID()
	return &storage.ProposalPreimage{
		FormatVersion: recordFormat, Snapshot: record.GetPublished().GetBody(),
		Pointer: &storage.PointerBody{
			SnapshotId: id.String(), SnapshotLocation: s.layout.location(snapshotName(id)), Sequence: snapshot.GetSequence(),
			TransactionId: string(snapshot.GetTransaction()), AttemptId: uint64(snapshot.GetAttempt()),
			RequestDigest: digestText(snapshot.GetRequestDigest()), GenerationRecord: storedRef(snapshot.GetGenerationProof()),
		},
		Result: storedRef(result), Validation: storedRef(validation), PublicationLeaseId: lease,
	}, nil
}

// proposed is a fresh proposal: the candidate snapshot's ID and exact bytes, its pointer and the proposal record.
type proposed struct {
	record    *storage.ProposalRecord
	data      []byte
	id        model.SnapshotID
	snapshot  []byte
	candidate model.ObjectRef
	pointer   *storage.CurrentRecord
}

// propose builds a fresh proposal of snapshot under a new publication lease ID. It computes the proposal digest,
// encodes the candidate snapshot that carries it, and encodes the exact pointer bytes and the proposal record, which
// binds the attempt's intent, execution, inventory, registration and reservation.
func (s *Store) propose(ctx context.Context, intent *storage.IntentRecord, execution *storage.AttemptExecution, snapshot model.CatalogSnapshot,
	result, validation, inventory model.ObjectRef) (proposed, error) {
	im := snapshot.Immutable()
	preimage, err := s.proposalPreimage(ctx, &im, result, validation, newID())
	if err != nil {
		return proposed{}, err
	}
	digest, err := semanticDigest(ctx, kindProposal, preimage)
	if err != nil {
		return proposed{}, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, fmt.Errorf("proposal preimage: %w", err))
	}
	data, sum, err := EncodeSnapshot(ctx, im.SetProposalDigest(digest))
	if err != nil {
		return proposed{}, err
	}
	current := &storage.CurrentRecord{FormatVersion: recordFormat, Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
		Body: proto.Clone(preimage.GetPointer()).(*storage.PointerBody), SnapshotSha256: digestText(sum), ProposalDigest: digestText(digest),
	}}}
	pointer, err := encode(ctx, current)
	if err != nil {
		return proposed{}, err
	}
	record := &storage.ProposalRecord{
		FormatVersion: recordFormat, TransactionId: intent.GetTransactionId(), AttemptId: intent.GetAttemptId(),
		RequestDigest: intent.GetRequestDigest(), BaseEtag: intent.GetBaseEtag(),
		Intent: proto.Clone(execution.GetIntent()).(*storage.Ref), Inventory: storedRef(inventory),
		RegistrationId: intent.GetRegistrationId(), ReservationTicketId: intent.GetReservationTicketId(), Preimage: preimage,
		ProposalDigest: digestText(digest), SnapshotSha256: digestText(sum), PointerBytes: pointer,
	}
	recordData, err := encode(ctx, record)
	if err != nil {
		return proposed{}, err
	}
	candidate := model.ObjectRef{Location: s.layout.location(snapshotName(im.GetID())), Digest: sum, Size: int64(len(data))}
	return proposed{record: record, data: recordData, id: im.GetID(), snapshot: data, candidate: candidate, pointer: current}, nil
}

// sameProposal requires a stored proposal of an attempt to bind its intent and execution and to propose exactly what a
// fresh proposal of snapshot would: the same snapshot body at the stored ID and commit time, pointer, validation
// receipt and inventory, under the stored publication lease. The stored result must be at the attempt's layout name;
// the caller compares its content. A proposal that differs only by its caller's inputs is a permanent conflict.
func (s *Store) sameProposal(ctx context.Context, record *storage.ProposalRecord, intent *storage.IntentRecord, execution *storage.AttemptExecution,
	snapshot model.CatalogSnapshot, validation, inventory model.ObjectRef) (model.ObjectRef, error) {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(intent.GetAttemptId())
	stored := record.GetPreimage()
	if record.GetTransactionId() != string(tx) || record.GetAttemptId() != uint64(n) || record.GetRequestDigest() != intent.GetRequestDigest() ||
		!proto.Equal(record.GetIntent(), execution.GetIntent()) || record.GetBaseEtag() != intent.GetBaseEtag() ||
		record.GetRegistrationId() != intent.GetRegistrationId() || record.GetReservationTicketId() != intent.GetReservationTicketId() {
		return model.ObjectRef{}, corrupt(ctx, "proposal of attempt %d of transaction %s does not bind its intent", n, tx)
	}
	result, err := storageRef(ctx, stored.GetResult())
	if err != nil {
		return model.ObjectRef{}, err
	}
	if rel, err := s.resolveRef(ctx, "proposal result", result); err != nil || rel != resultName(tx, n) {
		return model.ObjectRef{}, corrupt(ctx, "proposal result of attempt %d of transaction %s is not at its layout name", n, tx)
	}
	if snapshot.ID, err = storedID[model.SnapshotID](ctx, "proposal snapshot ID", stored.GetSnapshot().GetSnapshotId()); err != nil {
		return model.ObjectRef{}, err
	}
	snapshot.CommittedAt = stored.GetSnapshot().GetCommittedAt().AsTime()
	im := snapshot.Immutable()
	want, err := s.proposalPreimage(ctx, &im, result, validation, stored.GetPublicationLeaseId())
	if err != nil {
		return model.ObjectRef{}, err
	}
	if !proto.Equal(want, stored) || !sameStoredRef(record.GetInventory(), inventory) {
		return model.ObjectRef{}, conflicting(ctx, "attempt %d of transaction %s already prepared another proposal", n, tx)
	}
	return result, nil
}

// candidateOf reads the candidate snapshot a proposal names and requires it to be exactly the proposal's preimage
// body under the proposal's digest.
func (s *Store) candidateOf(ctx context.Context, record *storage.ProposalRecord) (model.ImCatalogSnapshot, model.ObjectRef, error) {
	body := record.GetPreimage().GetSnapshot()
	id, err := storedID[model.SnapshotID](ctx, "proposal snapshot ID", body.GetSnapshotId())
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	digest, err := digestOf(ctx, record.GetSnapshotSha256())
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	obj, err := s.readRef(ctx, "candidate snapshot", model.ObjectRef{Location: s.layout.location(snapshotName(id)), Digest: digest},
		snapshotName(id), maxRecordBytes)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	snapshot, err := DecodeSnapshot(ctx, obj.data, digest)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, err
	}
	stored, err := snapshotRecord(&budget{ctx: ctx}, &snapshot)
	if err != nil || snapshot.GetID() != id || digestText(snapshot.GetProposalDigest()) != record.GetProposalDigest() ||
		!proto.Equal(stored.GetPublished().GetBody(), body) {
		return model.ImCatalogSnapshot{}, model.ObjectRef{}, corrupt(ctx, "candidate snapshot %s is not its proposal's", id)
	}
	return snapshot, obj.ref, nil
}
