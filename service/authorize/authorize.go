// Package authorize decides access to Iceflow tables and cluster administration by the grants of the current verified
// catalog and the deployment administrator allowlist.
//
// Policy serves the service's own checks: it loads the current catalog once per check and never caches grants. Access
// is the catalog's catalog.AccessChecker: it authenticates credentials through an auth.Authenticator and evaluates the
// current snapshot each check supplies, so the catalog can authorize a command at admission and again under its
// publication lease without reading itself. Both share one evaluator.
//
// Authority comes from nothing else:
//   - READ or READ_WRITE on a table's stable UUID authorizes reading its rows; WRITE or READ_WRITE authorizes changing
//     them. A grant on the UUID of a dropped or recreated table authorizes nothing under the reused name.
//   - Namespace CREATE authorizes creating a table there with the explicit initial ACL the request proposes. The
//     creator gains no implicit grant.
//   - RESTORE authorizes restoring a table's history, which also needs WRITE; a restore keeps the table's current
//     constraints. REFERENCES on a previously published parent table authorizes a new foreign key to it; READ does
//     not imply it.
//   - A deployment administrator is an exact (Provider, TenantID, SubjectID) principal in the configured allowlist,
//     never a token role or group. It holds every table permission and capability, and only it may read or replace
//     grants and administer the cluster. It cannot bypass request shape: unbound or undeclared tables, nil table
//     UUIDs, a missing initial ACL, a foreign key to a parent that is not a previously published live table and a
//     restore source that is neither the current catalog nor a protected restore root fail for it too.
//
// A denial is a permanent Unauthorized error and a malformed request, plan or selector a permanent InvalidArgument
// error. Errors never carry principals or credentials.
package authorize

import (
	"cmp"
	"fmt"
	"iter"
	"slices"
	"strings"

	"github.com/element-of-surprise/iceflow/internal/catalogname"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// NewArgs are the arguments to New.
type NewArgs struct {
	// Catalog serves the current verified catalog whose grants each check evaluates. It is required.
	Catalog catalog.Metadata
	// Administrators is the deployment administrator allowlist of valid, distinct principals. An empty allowlist names
	// no administrator. New copies it.
	Administrators immutable.Slice[model.Principal]
}

// Policy authorizes the service's own reads, writes, inspections and grant reads by the current catalog's grants. It
// holds no grants: each current read checks cancellation before calling the catalog and discards a successful
// view if cancellation is observed on return.
// A Policy is safe for concurrent use.
type Policy struct {
	catalog catalog.Metadata
	rules   rules
}

// current reads one verified view unless ctx has already ended. After dispatch it preserves catalog failures
// and discards a canceled success.
func (p *Policy) current(ctx context.Context) (catalog.View, error) {
	if err := ctx.Err(); err != nil {
		return catalog.View{}, err
	}
	view, err := p.catalog.Current(ctx)
	if err != nil {
		return catalog.View{}, err
	}
	if err := ctx.Err(); err != nil {
		return catalog.View{}, err
	}
	return view, nil
}

// validate checks the provider and returns owned administrator rules without performing catalog I/O.
func (a NewArgs) validate(ctx context.Context) (rules, error) {
	if required.Missing(a.Catalog) {
		return rules{}, errors.ErrInvalidArgument(ctx, errors.New("authorization policy has no catalog"))
	}
	return newRules(ctx, a.Administrators)
}

// New returns a Policy over args.Catalog. A missing catalog or an invalid or repeated administrator is a permanent
// InvalidArgument error. Cancellation observed while building the allowlist returns no policy.
func New(ctx context.Context, args NewArgs) (*Policy, error) {
	r, err := args.validate(ctx)
	if err != nil {
		return nil, err
	}
	return &Policy{catalog: args.Catalog, rules: r}, nil
}

// ReadArgs are the arguments to Policy.Read.
type ReadArgs struct {
	// Principal is the authenticated reader.
	Principal model.Principal
	// Tables are the stable UUIDs of the tables whose rows the read returns.
	Tables immutable.Slice[model.TableID]
}

// WriteArgs are the arguments to Policy.Write.
type WriteArgs struct {
	// Request is the frozen request; its principal is the writer.
	Request model.Request
	// Plan is the execution plan compiled for Request against the current catalog: its effective sets, name bindings
	// and protected restore roots.
	Plan catalog.ExecutionPlan
}

// validate checks a's principal. The evaluator calls it after the current catalog loads, so catalog errors take
// precedence.
func (a ReadArgs) validate(ctx context.Context) error {
	return a.Principal.Validate(ctx)
}

// validate checks the principal of a's request. FreezeRequest produces every Request with a valid principal, and the
// zero Request's is invalid. The evaluator calls it after the current catalog loads, so catalog errors take precedence.
func (a WriteArgs) validate(ctx context.Context) error {
	return a.Request.Principal().Validate(ctx)
}

// Read authorizes args.Principal to read the rows of args.Tables. Each must be a table of the current catalog on which
// the principal holds READ or READ_WRITE, unless the principal is an administrator. A UUID absent from the current
// catalog, such as that of a dropped table whose name was reused, is denied even to an administrator. Catalog errors
// are returned unchanged.
func (p *Policy) Read(ctx context.Context, args ReadArgs) error {
	view, err := p.current(ctx)
	if err != nil {
		return err
	}
	return p.rules.read(ctx, args, view.Snapshot)
}

// Write authorizes args.Request against the current catalog, operation by operation in request order. Each operation
// and each result projection after it sees the tables earlier operations created, with only the permissions their
// proposed initial ACLs grant the principal, and never sees tables earlier operations dropped:
//   - Creating a table needs CREATE in its namespace and an explicit InitialACL. The deprecated acl field alone is an
//     InvalidArgument error, even for an administrator.
//   - The target of a drop, append, update, delete, merge, schema evolution or added constraint, and the table of a
//     dropped constraint, needs WRITE.
//   - Every table an append or merge source, query or result projection scans, including through joins and derived
//     relations, needs READ. A table the plan reads only to check integrity needs none.
//   - A new foreign key, created with its table or added later, needs REFERENCES on its parent, which must be a table
//     of the current catalog that no earlier operation dropped. A parent the request creates is an InvalidArgument
//     error, even for an administrator.
//   - A restore needs RESTORE and WRITE on the current table, a source table UUID that is the target's own and a
//     source snapshot that is the current catalog or a protected restore root of the plan. It keeps the table's
//     current constraints, so it needs no REFERENCES. Write reads no history: the catalog verifies, after this check,
//     that the source snapshot holds the table under its name and UUID.
//   - A constraint mode change only changes request-local checking, so it needs no permission, but each of its tables
//     must be a live effective table of the plan.
//   - Every effective write the request does not create, including every potential cascade target, needs WRITE.
//
// Every table an operation names must be in the request's declared read or write set and bound by the plan to a
// matching effective read or write, a current name must be bound to its current UUID, and no binding or effective
// table may be the nil UUID; a violation is an InvalidArgument error, even for an administrator. Catalog errors are
// returned unchanged.
func (p *Policy) Write(ctx context.Context, args WriteArgs) error {
	view, err := p.current(ctx)
	if err != nil {
		return err
	}
	return p.rules.write(ctx, args, view.Snapshot)
}

// Administrator authorizes principal only if it exactly matches a deployment administrator. A malformed principal is
// an InvalidArgument error. Cancellation discards an otherwise successful check.
func (p *Policy) Administrator(ctx context.Context, principal model.Principal) error {
	return p.rules.liveAdministrator(ctx, principal)
}

// ListTables lists names and stable UUIDs in one exact namespace for the authenticated principal bound to ctx.
// Only readable tables are listed, except that deployment administrators see every table in the namespace.
// Each page evaluates one fresh current snapshot. Its continuation is an exclusive name boundary, not a snapshot
// pin or a grant. Changes before that boundary are not revisited. Pages default to 100 and return at most 1000.
// The scan retains at most twice the page size plus two candidate names and returns no page on observed cancellation.
// Once enough readable names sort ahead of a candidate, the scan need not inspect that candidate's ACL.
// A malformed namespace or continuation is an InvalidArgument error; catalog errors are returned unchanged.
func (p *Policy) ListTables(ctx context.Context, req *pb.ListTablesRequest) (*pb.ListTablesResponse, error) {
	caller, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	ns := req.GetNamespace()
	if !validIdentifier(ns) {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("table listing requires a valid namespace"))
	}
	after := ""
	if token := req.GetPageToken(); token != "" {
		scope, name, ok := strings.Cut(token, "/")
		if !ok || scope != ns || !validIdentifier(name) {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("invalid table listing continuation"))
		}
		after = name
	}
	limit := int(min(req.GetPageSize(), 1000))
	if limit == 0 {
		limit = 100
	}
	view, err := p.current(ctx)
	if err != nil {
		return nil, err
	}
	tables := view.Snapshot.GetTables()
	admin := p.rules.hasAdmin(caller)
	keep := limit + 1 // The extra readable name proves that another page exists.
	names := make([]string, 0, min(tables.Len(), 2*keep))
	var cutoff string
	for key, t := range tables.All() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		name := key.Name()
		if key.Namespace() == ns && name > after && (cutoff == "" || name < cutoff) && (admin || hasGrant(&t, caller, readable)) {
			names = append(names, name)
			if len(names) == 2*keep {
				slices.Sort(names)
				names = names[:keep]
				cutoff = names[keep-1]
			}
		}
	}
	slices.Sort(names)
	page := &pb.ListTablesResponse{}
	if len(names) > limit {
		names = names[:limit]
		page.NextPageToken = ns + "/" + names[limit-1]
	}
	if len(names) != 0 {
		page.Tables = make([]*pb.TableInfo, len(names))
	}
	for i, name := range names {
		t, _ := tables.Get(model.NewTableName(ns, name))
		// Keep the two messages together without making a retained entry keep its whole page alive.
		entry := &struct {
			info pb.TableInfo
			key  pb.TableIdentifier
		}{key: pb.TableIdentifier{Namespace: ns, Name: name}}
		entry.info.Table, entry.info.Uuid = &entry.key, t.GetID().String()
		page.Tables[i] = &entry.info
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return page, nil
}

// Inspect reports what the current catalog stores for the authenticated caller bound to ctx, for exactly one selector.
// For a table, it reports the caller's stored data permission, whether it holds RESTORE and REFERENCES there and
// whether it holds CREATE in the table's namespace. For a namespace, which need not have tables, it reports whether the
// caller holds CREATE there. Administrator reports allowlist membership; an administrator's authority over every table
// is not folded into the other fields.
//
// A ctx without a valid principal is an Unauthenticated error, a missing, doubled or malformed selector an
// InvalidArgument error and an unknown table a NotFound error. The caller and selector are checked before any
// catalog read; catalog errors are returned unchanged. Cancellation observed after the view read or after
// assembling a successful report yields no report.
func (p *Policy) Inspect(ctx context.Context, req *pb.InspectAccessRequest) (*pb.InspectAccessResponse, error) {
	caller, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	table, namespace := req.GetTable(), req.GetNamespace()
	switch {
	case (table == nil) == (namespace == ""):
		return nil, errors.ErrInvalidArgument(ctx, errors.New("access inspection needs exactly one of a table and a namespace"))
	case table == nil && !validIdentifier(namespace):
		return nil, errors.ErrInvalidArgument(ctx, errors.New("access inspection namespace is malformed"))
	}
	name := tableName(table)
	if table != nil {
		if err := validateTableName(ctx, name); err != nil {
			return nil, err
		}
	}
	view, err := p.current(ctx)
	if err != nil {
		return nil, err
	}
	current := view.Snapshot
	resp := &pb.InspectAccessResponse{Principal: wirePrincipal(caller), Administrator: p.rules.hasAdmin(caller)}
	if table != nil {
		t, err := lookup(ctx, &current, name)
		if err != nil {
			return nil, err
		}
		namespace = name.Namespace()
		resp.Permission = permission(&t, caller)
		resp.Restore = contains(t.GetRestoreGrants(), caller)
		resp.References = contains(t.GetReferenceGrants(), caller)
	}
	resp.Create = mayCreate(&current, namespace, caller)
	return deliverObservation(ctx, resp)
}

// deliverObservation withholds a completed policy report when its caller has stopped waiting.
func deliverObservation[T any](ctx context.Context, report *T) (*T, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return report, nil
}

// Grants returns an owned copy of the current stored grants target names, for an authenticated deployment
// administrator bound to ctx. Principals are in (Provider, TenantID, SubjectID) order, and a namespace without grants
// has an empty set.
//
// A ctx without a valid principal is an Unauthenticated error, a non-administrator an Unauthorized error, a missing or
// malformed target an InvalidArgument error and an unknown table a NotFound error. The caller and target are
// checked before the catalog read. Catalog errors are returned unchanged. Cancellation observed after the view
// read or after copying and sorting the grant set yields no grant set.
func (p *Policy) Grants(ctx context.Context, target *admin.GrantTarget) (*admin.GrantSet, error) {
	caller, err := auth.Principal(ctx)
	if err != nil {
		return nil, err
	}
	if err := p.rules.administrator(ctx, caller); err != nil {
		return nil, err
	}
	name, namespace, err := grantReadTarget(ctx, target)
	if err != nil {
		return nil, err
	}
	view, err := p.current(ctx)
	if err != nil {
		return nil, err
	}
	current := view.Snapshot

	if namespace != "" {
		var principals []model.Principal
		for _, g := range current.GetCreateGrants().All() {
			if g.Namespace == namespace {
				principals = append(principals, g.Principal)
			}
		}
		grants := &admin.NamespaceGrants{Namespace: namespace, Principals: wirePrincipals(principals)}
		return deliverObservation(ctx, &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: grants}})
	}

	table, ok := current.GetTables().Get(name)
	if !ok {
		return nil, notFound(ctx, "table is not in the current catalog")
	}
	ref := &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}
	switch target.GetTarget().(type) {
	case *admin.GrantTarget_TableAcl:
		acl := table.GetACL().Copy()
		slices.SortFunc(acl, func(a, b model.Grant) int { return comparePrincipals(a.Principal, b.Principal) })
		grants := make([]*pb.Grant, 0, len(acl))
		for _, g := range acl {
			grants = append(grants, &pb.Grant{Principal: wirePrincipal(g.Principal), Permission: g.Permission})
		}
		return deliverObservation(ctx, &admin.GrantSet{Grants: &admin.GrantSet_TableAcl{TableAcl: &admin.TableACL{Table: ref, Grants: grants}}})
	case *admin.GrantTarget_TableRestore:
		grants := &admin.TableGrants{Table: ref, Principals: wirePrincipals(table.GetRestoreGrants().Copy())}
		return deliverObservation(ctx, &admin.GrantSet{Grants: &admin.GrantSet_TableRestore{TableRestore: grants}})
	default:
		grants := &admin.TableGrants{Table: ref, Principals: wirePrincipals(table.GetReferenceGrants().Copy())}
		return deliverObservation(ctx, &admin.GrantSet{Grants: &admin.GrantSet_TableReferences{TableReferences: grants}})
	}
}

// grantReadTarget selects one valid table name or namespace for a grant read without consulting catalog state.
func grantReadTarget(ctx context.Context, target *admin.GrantTarget) (model.TableName, string, error) {
	var zero model.TableName
	arm := target.GetTarget()
	if required.Missing(arm) {
		return zero, "", errors.ErrInvalidArgument(ctx, errors.New("grant read names no target"))
	}
	var id *pb.TableIdentifier
	switch t := arm.(type) {
	case *admin.GrantTarget_NamespaceCreate:
		if !validIdentifier(t.NamespaceCreate) {
			return zero, "", errors.ErrInvalidArgument(ctx, errors.New("grant target namespace is malformed"))
		}
		return zero, t.NamespaceCreate, nil
	case *admin.GrantTarget_TableAcl:
		id = t.TableAcl
	case *admin.GrantTarget_TableRestore:
		id = t.TableRestore
	case *admin.GrantTarget_TableReferences:
		id = t.TableReferences
	default:
		return zero, "", errors.ErrInvalidArgument(ctx, errors.New("unknown grant read target"))
	}
	name := tableName(id)
	if err := validateTableName(ctx, name); err != nil {
		return zero, "", err
	}
	return name, "", nil
}

// AccessArgs are the arguments to NewAccess.
type AccessArgs struct {
	// Authenticator establishes the principal a fresh credential proves. It is required.
	Authenticator auth.Authenticator
	// Administrators is the deployment administrator allowlist of valid, distinct principals. An empty allowlist names
	// no administrator. NewAccess copies it.
	Administrators immutable.Slice[model.Principal]
}

// Access is the catalog's catalog.AccessChecker. It authenticates through its Authenticator and evaluates the current
// snapshot each check supplies by the rules Policy applies to the catalog it loads, so it needs no catalog and can be
// built before one. An Access is safe for concurrent use.
type Access struct {
	authenticator auth.Authenticator
	rules         rules
}

var _ catalog.AccessChecker = (*Access)(nil)

// validate checks the authenticator and returns owned rules without authenticating a principal.
func (a AccessArgs) validate(ctx context.Context) (rules, error) {
	if required.Missing(a.Authenticator) {
		return rules{}, errors.ErrInvalidArgument(ctx, errors.New("access checker has no authenticator"))
	}
	return newRules(ctx, a.Administrators)
}

// NewAccess returns an Access over args.Authenticator. A missing authenticator or an invalid or repeated administrator
// is a permanent InvalidArgument error. Cancellation observed while building the allowlist returns no checker.
func NewAccess(ctx context.Context, args AccessArgs) (*Access, error) {
	r, err := args.validate(ctx)
	if err != nil {
		return nil, err
	}
	return &Access{authenticator: args.Authenticator, rules: r}, nil
}

// Authenticate returns the principal credential proves. It establishes identity only; the Check methods decide what
// that principal may do. Authenticator errors are returned unchanged.
func (a *Access) Authenticate(ctx context.Context, credential auth.Credential) (model.Principal, error) {
	return a.authenticator.Authenticate(ctx, credential)
}

// CheckRead authorizes check.Principal to read the rows of check.Sources in check.Current, as Policy.Read does.
func (a *Access) CheckRead(ctx context.Context, check catalog.ReadCheck) error {
	return a.rules.read(ctx, ReadArgs{Principal: check.Principal, Tables: check.Sources}, check.Current)
}

// CheckExecute authorizes check.Principal, which must be check.Command's own principal, to execute check.Command
// against check.Current:
//   - A request is authorized with check.Plan as Policy.Write does.
//   - Grant replacement and membership changes need a deployment administrator. Replaced table grants must belong to
//     a current table, or the check is a NotFound error. Checking that selector does not copy the replacement grants.
//   - Owner reassignment, compaction and snapshot expiration need a deployment administrator, and each table they name
//     must be current, or the check is a NotFound error.
//   - Generation recovery is an UnsupportedOperation error: cluster administration does not authorize it, and its
//     separate authority is not composed.
//
// A zero command or a principal other than the command's is an InvalidArgument error. An observed cancellation
// discards a successful check for every command kind without replacing a refusal.
func (a *Access) CheckExecute(ctx context.Context, check catalog.ExecuteCheck) (err error) {
	defer func() {
		if err == nil {
			err = ctx.Err()
		}
	}()
	if err := check.Principal.Validate(ctx); err != nil {
		return err
	}
	if check.Principal != check.Command.Principal() {
		return errors.ErrInvalidArgument(ctx, errors.New("checked principal is not the command's principal"))
	}
	current := check.Current
	command := check.Command.Command()
	switch command.Type() {
	case model.CommandTypeRequest:
		return a.rules.write(ctx, WriteArgs{Request: command.Request(), Plan: check.Plan}, current)
	case model.CommandTypeReplaceGrants:
		if err := a.rules.administrator(ctx, check.Principal); err != nil {
			return err
		}
		return grantTarget(ctx, &current, command.ReplaceGrants().Target())
	case model.CommandTypeAddMember, model.CommandTypeDrainMember, model.CommandTypeRemoveMember:
		return a.rules.administrator(ctx, check.Principal)
	case model.CommandTypeReassignOwners:
		return a.rules.maintain(ctx, check.Principal, current, command.ReassignOwners().Tables())
	case model.CommandTypeCompact:
		return a.rules.maintain(ctx, check.Principal, current, one(command.Compact().Table()))
	case model.CommandTypeExpire:
		return a.rules.maintain(ctx, check.Principal, current, one(command.Expire().Table()))
	case model.CommandTypeRecoverGeneration:
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("generation recovery authorization is not composed"), errors.ErrPermanent))
	default:
		return errors.ErrInvalidArgument(ctx, errors.New("command has no recognized kind"))
	}
}

// CheckAdminister authorizes check.Principal to look up check.Target's transaction outcomes: both must be valid
// principals, and check.Principal a deployment administrator. Cancellation discards an otherwise successful check.
func (a *Access) CheckAdminister(ctx context.Context, check catalog.AdministerCheck) error {
	if err := check.Target.Validate(ctx); err != nil {
		return err
	}
	return a.rules.liveAdministrator(ctx, check.Principal)
}

// rules are the deployment administrator allowlist and the evaluators Policy and Access share.
type rules struct {
	admins immutable.Map[model.Principal, struct{}]
}

// newRules retains exactly the principals it validates, discarding the entire allowlist on error or cancellation.
func newRules(ctx context.Context, admins immutable.Slice[model.Principal]) (rules, error) {
	if err := ctx.Err(); err != nil {
		return rules{}, err
	}
	seen := make(map[model.Principal]struct{}, admins.Len())
	for i, a := range admins.All() {
		if err := ctx.Err(); err != nil {
			return rules{}, err
		}
		if err := a.Validate(ctx); err != nil {
			return rules{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("administrator %d is not a valid principal", i))
		}
		if _, ok := seen[a]; ok {
			return rules{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("administrator %d repeats an earlier one", i))
		}
		seen[a] = struct{}{}
	}
	if err := ctx.Err(); err != nil {
		return rules{}, err
	}
	return rules{admins: immutable.NewMap(seen)}, nil
}

// hasAdmin reports exact membership in the validated deployment allowlist.
func (r rules) hasAdmin(p model.Principal) bool {
	_, ok := r.admins.Get(p)
	return ok
}

// administrator authorizes p only if it exactly matches an allowlisted administrator.
func (r rules) administrator(ctx context.Context, p model.Principal) error {
	if err := p.Validate(ctx); err != nil {
		return err
	}
	if !r.hasAdmin(p) {
		return errors.ErrUnauthorized(ctx, errors.New("principal is not a deployment administrator"))
	}
	return nil
}

// liveAdministrator completes a standalone administrator check without turning a denial into cancellation.
// Compound checks use administrator and finish checking their own target before discarding a canceled success.
func (r rules) liveAdministrator(ctx context.Context, p model.Principal) error {
	if err := r.administrator(ctx, p); err != nil {
		return err
	}
	return ctx.Err()
}

// locateIDs finds just the requested stable IDs in a verified snapshot. Unmatched IDs retain a zero entry.
func locateIDs(ctx context.Context, s model.ImCatalogSnapshot, ids iter.Seq2[int, model.TableID]) (map[model.TableID]model.ImTable, error) {
	tables := make(map[model.TableID]model.ImTable)
	for _, id := range ids {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		tables[id] = model.ImTable{}
	}
	remaining := len(tables)
	if remaining == 0 {
		return nil, ctx.Err()
	}
	for _, t := range s.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		id := t.GetID()
		if _, wanted := tables[id]; !wanted || id.IsZero() {
			continue
		}
		tables[id] = t
		remaining--
		if remaining == 0 {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return tables, nil
}

// locateID looks up one nonzero table UUID in this verified snapshot only. A missing ID yields the zero entry;
// the caller determines the refusal. An observed cancellation returns no entry.
func locateID(ctx context.Context, current model.ImCatalogSnapshot, id model.TableID) (model.ImTable, error) {
	if !id.IsZero() {
		for _, t := range current.GetTables().All() {
			if err := ctx.Err(); err != nil {
				return model.ImTable{}, err
			}
			if t.GetID() == id {
				return t, nil
			}
		}
	}
	return model.ImTable{}, ctx.Err()
}

// read checks the requested stable IDs in one verified snapshot and evaluates refusals in request order.
// Repeated IDs reuse only a successful check in this evaluation, never one from a previous call or snapshot.
func (r rules) read(ctx context.Context, args ReadArgs, current model.ImCatalogSnapshot) error {
	if err := args.validate(ctx); err != nil {
		return err
	}
	if args.Tables.Len() == 1 {
		t, err := locateID(ctx, current, args.Tables.Get(0))
		if err != nil {
			return err
		}
		return readEntry(ctx, t, args.Principal, r.hasAdmin(args.Principal))
	}
	tables, err := locateIDs(ctx, current, args.Tables.All())
	if err != nil {
		return err
	}
	p := args.Principal
	admin := r.hasAdmin(p)
	repeated := len(tables) < args.Tables.Len()
	for _, id := range args.Tables.All() {
		t, pending := tables[id]
		if !pending {
			continue // locateIDs included even absent targets; only a successful check removes a key.
		}
		if err := readEntry(ctx, t, p, admin); err != nil {
			return err
		}
		if repeated {
			delete(tables, id)
			if len(tables) == 0 {
				break
			}
		}
	}
	return ctx.Err()
}

// readEntry requires a live entry from the current verified catalog and a READ grant or administrator exception.
// The caller supplies the authenticated principal and its allowlist result, never a historical entry.
func readEntry(ctx context.Context, t model.ImTable, p model.Principal, admin bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if t.GetID().IsZero() {
		return errors.ErrUnauthorized(ctx, errors.New("a source table is not in the current catalog"))
	}
	if !admin && !hasGrant(&t, p, readable) {
		return errors.ErrUnauthorized(ctx, errors.New("principal lacks READ on a source table"))
	}
	return ctx.Err()
}

// maintain checks administrator status before locating the frozen command's targets in this verified snapshot.
// One target needs no index; for several, only the remaining UUIDs are retained, not catalog entries or grants.
func (r rules) maintain(ctx context.Context, p model.Principal, current model.ImCatalogSnapshot, tables immutable.Slice[model.TableID]) error {
	if err := r.administrator(ctx, p); err != nil {
		return err
	}
	if tables.Len() == 1 {
		t, err := locateID(ctx, current, tables.Get(0))
		if err != nil {
			return err
		}
		if t.GetID().IsZero() {
			return notFound(ctx, "maintained table is not in the current catalog")
		}
		return ctx.Err()
	}
	missing := make(map[model.TableID]struct{}, tables.Len())
	for _, id := range tables.All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		missing[id] = struct{}{}
	}
	for _, t := range current.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		delete(missing, t.GetID())
		if len(missing) == 0 {
			break
		}
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(missing) != 0 {
		return notFound(ctx, "maintained table is not in the current catalog")
	}
	return nil
}

// write authorizes args against current. Its UUID lookup belongs to this evaluation only; see [Policy.Write].
func (r rules) write(ctx context.Context, args WriteArgs, current model.ImCatalogSnapshot) error {
	if err := args.validate(ctx); err != nil {
		return err
	}
	p, plan := args.Request.Principal(), args.Plan
	wire := args.Request.Wire()
	if wire == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("no request to authorize"))
	}
	e := &evaluation{
		principal: p,
		admin:     r.hasAdmin(p),
		current:   current,
		published: make(map[model.TableID]model.ImTable),
		plan:      plan,
		readSet:   names(wire.GetReadSet()),
		writeSet:  names(wire.GetWriteSet()),
		reads:     set(plan.Sets.Reads),
		writes:    set(plan.Sets.Writes),
		created:   map[model.TableID]pb.TablePermission{},
		dropped:   map[model.TableID]bool{},
	}
	if err := e.bindings(ctx); err != nil {
		return err
	}
	operations := wire.GetOperations()
	results := make([][]*pb.QueryPlan, len(operations))
	for _, result := range wire.GetResults() {
		i := int(result.GetOperation())
		if i >= len(operations) {
			return errors.ErrInvalidArgument(ctx, errors.New("result projection follows no operation"))
		}
		results[i] = append(results[i], result.GetQuery())
	}
	for i, op := range operations {
		if err := e.operation(ctx, i, op); err != nil {
			return err
		}
		for _, q := range results[i] {
			if err := e.query(ctx, i, q); err != nil {
				return err
			}
		}
	}
	return e.final(ctx)
}

// evaluation is one ordered authorization of a request. Its overlay records the tables the operations evaluated so
// far created and dropped, and the permission each created table's proposed ACL grants the principal. Its published
// table cache starts with current name bindings and is expanded only if a lookup needs an unbound UUID.
type evaluation struct {
	principal model.Principal
	admin     bool
	current   model.ImCatalogSnapshot
	published map[model.TableID]model.ImTable
	indexed   bool
	lastACL   model.TableID
	lastPerm  pb.TablePermission
	plan      catalog.ExecutionPlan
	readSet   map[model.TableName]bool
	writeSet  map[model.TableName]bool
	reads     map[model.TableID]bool
	writes    map[model.TableID]bool
	created   map[model.TableID]pb.TablePermission
	dropped   map[model.TableID]bool
}

// bindings checks that the plan binds each name to a distinct non-nil UUID, a current name to its current table's and
// a new name to one no current table has, and that its effective sets name no nil UUID.
func (e *evaluation) bindings(ctx context.Context) error {
	for _, ids := range []immutable.Slice[model.TableID]{e.plan.Sets.Reads, e.plan.Sets.Writes} {
		for _, id := range ids.All() {
			if id.IsZero() {
				return errors.ErrInvalidArgument(ctx, errors.New("plan's effective sets name the nil table UUID"))
			}
		}
	}
	seen := make(map[model.TableID]bool, e.plan.Bindings.Len())
	tables := e.current.GetTables()
	for name, id := range e.plan.Bindings.All() {
		t, named := tables.Get(name)
		switch {
		case id.IsZero():
			return errors.ErrInvalidArgument(ctx, errors.New("plan binds a table name to the nil table UUID"))
		case seen[id]:
			return errors.ErrInvalidArgument(ctx, errors.New("plan binds two table names to one table UUID"))
		case named && t.GetID() != id:
			return errors.ErrInvalidArgument(ctx, errors.New("plan binds a current table name to another table's UUID"))
		case named:
			e.published[id] = t
		default:
			if _, used := e.publishedTable(id); used {
				return errors.ErrInvalidArgument(ctx, errors.New("plan binds a new table name to a current table's UUID"))
			}
		}
		seen[id] = true
	}
	return nil
}

func (e *evaluation) operation(ctx context.Context, i int, op *pb.Operation) error {
	switch o := op.GetOperation().(type) {
	case *pb.Operation_Create:
		return e.create(ctx, i, o.Create)
	case *pb.Operation_Drop:
		id, err := e.target(ctx, i, o.Drop.GetTable())
		if err != nil {
			return err
		}
		e.dropped[id] = true
		return nil
	case *pb.Operation_Append:
		if _, err := e.target(ctx, i, o.Append.GetTable()); err != nil {
			return err
		}
		return e.query(ctx, i, o.Append.GetSource().GetQuery())
	case *pb.Operation_Merge:
		if _, err := e.target(ctx, i, o.Merge.GetTable()); err != nil {
			return err
		}
		return e.query(ctx, i, o.Merge.GetSource().GetQuery())
	case *pb.Operation_Update:
		_, err := e.target(ctx, i, o.Update.GetTable())
		return err
	case *pb.Operation_Delete:
		_, err := e.target(ctx, i, o.Delete.GetTable())
		return err
	case *pb.Operation_Evolve:
		_, err := e.target(ctx, i, o.Evolve.GetTable())
		return err
	case *pb.Operation_AddConstraint:
		if _, err := e.target(ctx, i, o.AddConstraint.GetTable()); err != nil {
			return err
		}
		return e.references(ctx, i, o.AddConstraint.GetConstraint())
	case *pb.Operation_DropConstraint:
		return e.constrained(ctx, i, o.DropConstraint.GetConstraint(), true)
	case *pb.Operation_ConstraintMode:
		for _, c := range o.ConstraintMode.GetConstraints() {
			if err := e.constrained(ctx, i, c, false); err != nil {
				return err
			}
		}
		return nil
	case *pb.Operation_Restore:
		return e.restore(ctx, i, o.Restore)
	case *pb.Operation_Query:
		return e.query(ctx, i, o.Query)
	default:
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d has no recognized kind", i))
	}
}

// live returns the permission the principal holds on table id as of operation i. A table an earlier operation dropped,
// or that is neither current nor created yet, is an InvalidArgument error.
func (e *evaluation) live(ctx context.Context, i int, id model.TableID) (pb.TablePermission, error) {
	if e.dropped[id] {
		return 0, errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d uses a table an earlier operation dropped", i))
	}
	if perm, ok := e.created[id]; ok {
		return perm, nil
	}
	t, ok := e.publishedTable(id)
	if !ok {
		return 0, errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d uses a table that does not exist yet", i))
	}
	return e.publishedPermission(t), nil
}

// publishedPermission reuses the last ACL union for this principal and this evaluation's immutable catalog.
// Only resolved published tables with nonzero IDs qualify; created and dropped tables are handled separately.
func (e *evaluation) publishedPermission(t model.ImTable) pb.TablePermission {
	if id := t.GetID(); id != e.lastACL {
		e.lastACL, e.lastPerm = id, permission(&t, e.principal)
	}
	return e.lastPerm
}

// target resolves the table operation i mutates: a live table in the declared write set that the plan binds to an
// effective write. The principal needs WRITE on it.
func (e *evaluation) target(ctx context.Context, i int, table *pb.TableIdentifier) (model.TableID, error) {
	name := tableName(table)
	id, bound := e.plan.Bindings.Get(name)
	if !e.writeSet[name] || !bound || !e.writes[id] {
		return model.TableID{}, errors.ErrInvalidArgument(ctx,
			fmt.Errorf("operation %d writes a table outside its declared and effective write sets", i))
	}
	perm, err := e.live(ctx, i, id)
	if err != nil {
		return model.TableID{}, err
	}
	if !e.admin && !writable(perm) {
		return model.TableID{}, errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks WRITE on its target", i))
	}
	return id, nil
}

// query authorizes every table q scans, through joins and derived relations, as a source of operation i. A nil q,
// such as the source of literal rows, reads nothing.
func (e *evaluation) query(ctx context.Context, i int, q *pb.QueryPlan) error {
	if q.GetFrom() == nil {
		return nil
	}
	return e.relation(ctx, i, q.GetFrom())
}

func (e *evaluation) relation(ctx context.Context, i int, r *pb.Relation) error {
	switch s := r.GetSource().(type) {
	case *pb.Relation_Table:
		return e.source(ctx, i, s.Table.GetTable())
	case *pb.Relation_Join:
		if err := e.relation(ctx, i, s.Join.GetLeft()); err != nil {
			return err
		}
		return e.relation(ctx, i, s.Join.GetRight())
	case *pb.Relation_Derived:
		return e.query(ctx, i, s.Derived.GetQuery())
	default:
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d reads a relation of no recognized kind", i))
	}
}

// source authorizes a table scanned as of operation i: a live table in the declared read set that the plan binds to
// an effective read. The principal needs READ on it.
func (e *evaluation) source(ctx context.Context, i int, table *pb.TableIdentifier) error {
	name := tableName(table)
	id, bound := e.plan.Bindings.Get(name)
	if !e.readSet[name] || !bound || !e.reads[id] {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d reads a table outside its declared and effective read sets", i))
	}
	perm, err := e.live(ctx, i, id)
	if err != nil {
		return err
	}
	if !e.admin && !readable(perm) {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks READ on a source table", i))
	}
	return nil
}

// create authorizes operation i to create a table, which the plan must bind to a new effective write, and records the
// permission its proposed ACL grants the principal.
func (e *evaluation) create(ctx context.Context, i int, c *pb.CreateTable) error {
	name := tableName(c.GetTable())
	id, bound := e.plan.Bindings.Get(name)
	_, published := e.publishedTable(id)
	_, again := e.created[id]
	if !e.writeSet[name] || !bound || !e.writes[id] || published || again {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d creates a table its plan does not bind as a new effective write", i))
	}
	if c.GetInitialAcl() == nil {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d creates a table without an explicit initial ACL", i))
	}
	if !e.admin && !mayCreate(&e.current, name.Namespace(), e.principal) {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks CREATE in the namespace", i))
	}
	for _, constraint := range c.GetConstraints() {
		if err := e.references(ctx, i, constraint); err != nil {
			return err
		}
	}
	var perm pb.TablePermission
	for _, g := range c.GetInitialAcl().GetGrants() {
		if modelPrincipal(g.GetPrincipal()) == e.principal {
			perm = union(perm, g.GetPermission())
		}
	}
	e.created[id] = perm
	return nil
}

// references authorizes a new constraint of operation i. A foreign key's parent must be a table of the current catalog
// that no earlier operation dropped, never one the request creates, even for an administrator, and the principal
// needs REFERENCES on it. Other kinds need nothing.
func (e *evaluation) references(ctx context.Context, i int, c *pb.Constraint) error {
	fk := c.GetForeignKey()
	if fk == nil {
		return nil
	}
	parent, err := model.ParseTableID(ctx, fk.GetParentTableUuid())
	if err != nil {
		return err
	}
	t, published := e.publishedTable(parent)
	if !published || e.dropped[parent] {
		return errors.ErrInvalidArgument(ctx,
			fmt.Errorf("operation %d adds a foreign key whose parent is not a live, previously published table", i))
	}
	if !e.admin && !contains(t.GetReferenceGrants(), e.principal) {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks REFERENCES on a foreign key's parent", i))
	}
	return nil
}

// constrained authorizes operation i's use of a constraint's table: a live current table the plan binds by its
// current name to an effective table. Dropping the constraint also needs the table in the declared and effective write
// sets and WRITE on it.
func (e *evaluation) constrained(ctx context.Context, i int, ref *pb.ConstraintReference, drop bool) error {
	id, err := model.ParseTableID(ctx, ref.GetTableUuid())
	if err != nil {
		return err
	}
	t, ok := e.publishedTable(id)
	if !ok || e.dropped[id] {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d names a constraint of a table that is not live and current", i))
	}
	name := t.GetName()
	if bound, ok := e.plan.Bindings.Get(name); !ok || bound != id {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d names a constraint of a table its plan does not bind", i))
	}
	if !drop {
		if !e.reads[id] && !e.writes[id] {
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d names a constraint of a table outside the effective sets", i))
		}
		return nil
	}
	if !e.writeSet[name] || !e.writes[id] {
		return errors.ErrInvalidArgument(ctx,
			fmt.Errorf("operation %d drops a constraint of a table outside its declared and effective write sets", i))
	}
	if !e.admin && !writable(e.publishedPermission(t)) {
		return errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks WRITE on a constraint's table", i))
	}
	return nil
}

// restore authorizes operation i to restore a live current table, keeping its current constraints, from a source
// snapshot that is the current catalog or a protected restore root of the plan.
func (e *evaluation) restore(ctx context.Context, i int, r *pb.Restore) error {
	name := tableName(r.GetTable())
	id, bound := e.plan.Bindings.Get(name)
	t, published := e.publishedTable(id)
	if !e.writeSet[name] || !bound || !e.writes[id] || !published || e.dropped[id] {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d restores a table that is not a live, current effective write", i))
	}
	sourceTable, err := model.ParseTableID(ctx, r.GetSourceTableUuid())
	if err != nil {
		return err
	}
	if sourceTable != id {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("operation %d restores another table's history", i))
	}
	snapshot, err := model.ParseSnapshotID(ctx, r.GetSourceSnapshotId())
	if err != nil {
		return err
	}
	if !e.restoreSource(snapshot) {
		return errors.ErrInvalidArgument(ctx,
			fmt.Errorf("operation %d restores from a snapshot that is neither current nor a protected restore root", i))
	}
	if !e.admin {
		if !contains(t.GetRestoreGrants(), e.principal) {
			return errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks RESTORE on its target", i))
		}
		if !hasGrant(&t, e.principal, writable) {
			return errors.ErrUnauthorized(ctx, fmt.Errorf("operation %d: principal lacks WRITE on its target", i))
		}
	}
	return nil
}

// restoreSource reports whether a restore may read snapshot id: the current catalog or a protected restore root of the
// plan.
func (e *evaluation) restoreSource(id model.SnapshotID) bool {
	if id == e.current.GetID() {
		return true
	}
	for _, root := range e.plan.RestoreRoots.All() {
		if root == id {
			return true
		}
	}
	return false
}

// final checks the plan's effective sets after every operation. Each effective read must be a current or created
// table; it needs no READ, since only scanned sources return rows. Each effective write the request did not create,
// including every potential cascade target, must be a current table the principal may WRITE.
func (e *evaluation) final(ctx context.Context) error {
	for _, id := range e.plan.Sets.Reads.All() {
		_, published := e.publishedTable(id)
		_, created := e.created[id]
		if !published && !created {
			return errors.ErrInvalidArgument(ctx, errors.New("effective reads name a table that is neither current nor created"))
		}
	}
	for _, id := range e.plan.Sets.Writes.All() {
		if _, created := e.created[id]; created {
			continue
		}
		t, ok := e.publishedTable(id)
		if !ok {
			return errors.ErrInvalidArgument(ctx, errors.New("effective writes name a table that is neither current nor created"))
		}
		if !e.admin && !hasGrant(&t, e.principal, writable) {
			return errors.ErrUnauthorized(ctx, errors.New("principal lacks WRITE on an effective write table"))
		}
	}
	return nil
}

// grantTarget checks the selector without reading the replacement ACL. A table must exist in the current snapshot;
// a namespace need only be well formed.
func grantTarget(ctx context.Context, current *model.ImCatalogSnapshot, target *admin.GrantTarget) error {
	name, namespace, err := grantReadTarget(ctx, target)
	if err != nil || namespace != "" {
		return err
	}
	_, err = lookup(ctx, current, name)
	return err
}

// validateTableName rejects an incomplete or malformed table selector without consulting catalog state.
func validateTableName(ctx context.Context, name model.TableName) error {
	if !validIdentifier(name.Namespace()) || !validIdentifier(name.Name()) {
		return errors.ErrInvalidArgument(ctx, errors.New("table identifier is missing or malformed"))
	}
	return nil
}

// lookup returns the table at a validated name or a NotFound error when absent from the current snapshot.
func lookup(ctx context.Context, current *model.ImCatalogSnapshot, name model.TableName) (model.ImTable, error) {
	t, ok := current.GetTables().Get(name)
	if !ok {
		return model.ImTable{}, notFound(ctx, "table is not in the current catalog")
	}
	return t, nil
}

func notFound(ctx context.Context, msg string) error {
	return errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.Join(errors.New(msg), errors.ErrPermanent))
}

// publishedTable resolves id against this evaluation's immutable catalog, never its CREATE overlay. A missing
// name binding cannot establish absence: on the first miss index the complete catalog, including unbound tables.
func (e *evaluation) publishedTable(id model.TableID) (model.ImTable, bool) {
	t, ok := e.published[id]
	if ok || e.indexed {
		return t, ok
	}
	tables := e.current.GetTables()
	e.published = make(map[model.TableID]model.ImTable, tables.Len())
	for _, table := range tables.All() {
		e.published[table.GetID()] = table
	}
	e.indexed = true
	t, ok = e.published[id]
	return t, ok
}

// hasGrant reports whether any stored grant for p satisfies accepts, without inspecting later grants after a match.
func hasGrant(t *model.ImTable, p model.Principal, accepts func(pb.TablePermission) bool) bool {
	for _, g := range t.GetACL().All() {
		if g.Principal == p && accepts(g.Permission) {
			return true
		}
	}
	return false
}

// permission returns the union of the permissions t's stored ACL grants p.
func permission(t *model.ImTable, p model.Principal) pb.TablePermission {
	var perm pb.TablePermission
	for _, g := range t.GetACL().All() {
		if g.Principal == p {
			perm = union(perm, g.Permission)
			if perm == pb.TablePermission_TABLE_PERMISSION_READ_WRITE {
				return perm
			}
		}
	}
	return perm
}

func union(a, b pb.TablePermission) pb.TablePermission {
	r, w := readable(a) || readable(b), writable(a) || writable(b)
	switch {
	case r && w:
		return pb.TablePermission_TABLE_PERMISSION_READ_WRITE
	case r:
		return pb.TablePermission_TABLE_PERMISSION_READ
	case w:
		return pb.TablePermission_TABLE_PERMISSION_WRITE
	}
	return pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED
}

func readable(p pb.TablePermission) bool {
	return p == pb.TablePermission_TABLE_PERMISSION_READ || p == pb.TablePermission_TABLE_PERMISSION_READ_WRITE
}

func writable(p pb.TablePermission) bool {
	return p == pb.TablePermission_TABLE_PERMISSION_WRITE || p == pb.TablePermission_TABLE_PERMISSION_READ_WRITE
}

func mayCreate(s *model.ImCatalogSnapshot, namespace string, p model.Principal) bool {
	for _, g := range s.GetCreateGrants().All() {
		if g.Namespace == namespace && g.Principal == p {
			return true
		}
	}
	return false
}

func contains(principals immutable.Slice[model.Principal], p model.Principal) bool {
	for _, q := range principals.All() {
		if q == p {
			return true
		}
	}
	return false
}

// one supplies the sole target of a frozen compaction or expiration command.
func one(id model.TableID) immutable.Slice[model.TableID] {
	return immutable.NewSlice([]model.TableID{id})
}

func tableName(t *pb.TableIdentifier) model.TableName {
	return model.NewTableName(t.GetNamespace(), t.GetName())
}

func names(tables []*pb.TableIdentifier) map[model.TableName]bool {
	m := make(map[model.TableName]bool, len(tables))
	for _, t := range tables {
		m[tableName(t)] = true
	}
	return m
}

func set(ids immutable.Slice[model.TableID]) map[model.TableID]bool {
	m := make(map[model.TableID]bool, ids.Len())
	for _, id := range ids.All() {
		m[id] = true
	}
	return m
}

func modelPrincipal(p *pb.Principal) model.Principal {
	return model.Principal{Provider: p.GetProvider(), TenantID: p.GetTenantId(), SubjectID: p.GetSubjectId()}
}

func wirePrincipal(p model.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID}
}

// wirePrincipals returns principals in (Provider, TenantID, SubjectID) order; it sorts the caller's slice.
func wirePrincipals(principals []model.Principal) []*pb.Principal {
	slices.SortFunc(principals, comparePrincipals)
	out := make([]*pb.Principal, 0, len(principals))
	for _, p := range principals {
		out = append(out, wirePrincipal(p))
	}
	return out
}

func comparePrincipals(a, b model.Principal) int {
	return cmp.Or(strings.Compare(a.Provider, b.Provider), strings.Compare(a.TenantID, b.TenantID),
		strings.Compare(a.SubjectID, b.SubjectID))
}

// validIdentifier accepts exact namespace or table text, as model does: nonempty valid UTF-8 without "/" or controls.
func validIdentifier(s string) bool {
	return catalogname.Valid(s)
}
