package model

import (
	"cmp"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/command"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/immutable"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

//go:generate go tool github.com/gostdlib/base/values/generators/union -n Command -t Request,ReplaceGrants,AddMember,DrainMember,RemoveMember,ReassignOwners,RecoverGeneration,Compact,Expire

// ExecutionMode separates catalog publication from durable reads.
type ExecutionMode uint8

const (
	// ModeUnknown is the zero ExecutionMode, which no frozen command has.
	ModeUnknown ExecutionMode = iota
	// ModePublication is a command that may publish a catalog snapshot.
	ModePublication
	// ModeReadOnly is a durable read: an Execute request with an empty declared write set.
	ModeReadOnly
)

// Request kinds, the K that a request digest binds. Public and administrative kinds are fully qualified gRPC paths;
// internal kinds are versioned names whose normalized request is an iceflow.command.InternalCommand.
const (
	KindExecute           = "/iceflow.TransactionService/ExecuteTransaction"
	KindReplaceGrants     = "/iceflow.admin.AccessAdminService/ReplaceGrants"
	KindAddMember         = "/iceflow.admin.ClusterService/AddMember"
	KindDrainMember       = "/iceflow.admin.ClusterService/DrainMember"
	KindRemoveMember      = "/iceflow.admin.ClusterService/RemoveMember"
	KindReassignOwners    = "iceflow.internal.v1.ReassignOwners"
	KindRecoverGeneration = "iceflow.internal.v1.RecoverGeneration"
	KindCompact           = "iceflow.internal.v1.Compact"
	KindExpire            = "iceflow.internal.v1.Expire"
)

// ReplaceGrants is a frozen, normalized administrative grant replacement. Its grant set's principals are sorted by
// (provider, tenant ID, subject ID) and contain no duplicate.
type ReplaceGrants struct {
	// wire is the frozen, normalized request. Only this value and its copies reference it, and nothing mutates it; it
	// is nil for the zero ReplaceGrants.
	wire *admin.ReplaceGrantsRequest
}

// Wire returns an independent deep copy, or nil for the zero ReplaceGrants.
func (r ReplaceGrants) Wire() *admin.ReplaceGrantsRequest { return r.wire.CloneVT() }

// Target returns a caller-owned selector without copying any grants or principals. A zero replacement has no target.
// The selector identifies the requested change; it does not authorize it or show that the named table exists.
func (r ReplaceGrants) Target() *admin.GrantTarget {
	switch g := r.wire.GetGrants().GetGrants().(type) {
	case *admin.GrantSet_TableAcl:
		return &admin.GrantTarget{Target: &admin.GrantTarget_TableAcl{TableAcl: g.TableAcl.GetTable().CloneVT()}}
	case *admin.GrantSet_NamespaceCreate:
		return &admin.GrantTarget{Target: &admin.GrantTarget_NamespaceCreate{NamespaceCreate: g.NamespaceCreate.GetNamespace()}}
	case *admin.GrantSet_TableRestore:
		return &admin.GrantTarget{Target: &admin.GrantTarget_TableRestore{TableRestore: g.TableRestore.GetTable().CloneVT()}}
	case *admin.GrantSet_TableReferences:
		return &admin.GrantTarget{Target: &admin.GrantTarget_TableReferences{TableReferences: g.TableReferences.GetTable().CloneVT()}}
	default:
		return nil
	}
}

// AddMember is a frozen administrative request to add one voter. Its member's generation and state are server-owned
// and must be unset.
type AddMember struct {
	// wire is the frozen request. Only this value and its copies reference it, and nothing mutates it; it is nil for
	// the zero AddMember.
	wire *admin.AddMemberRequest
}

// Wire returns an independent deep copy, or nil for the zero AddMember.
func (r AddMember) Wire() *admin.AddMemberRequest { return r.wire.CloneVT() }

// DrainMember is a frozen administrative request to drain one node.
type DrainMember struct {
	// wire is the frozen request. Only this value and its copies reference it, and nothing mutates it; it is nil for
	// the zero DrainMember.
	wire *admin.DrainMemberRequest
}

// Wire returns an independent deep copy, or nil for the zero DrainMember.
func (r DrainMember) Wire() *admin.DrainMemberRequest { return r.wire.CloneVT() }

// RemoveMember is a frozen administrative request to remove one node.
type RemoveMember struct {
	// wire is the frozen request. Only this value and its copies reference it, and nothing mutates it; it is nil for
	// the zero RemoveMember.
	wire *admin.RemoveMemberRequest
}

// Wire returns an independent deep copy, or nil for the zero RemoveMember.
func (r RemoveMember) Wire() *admin.RemoveMemberRequest { return r.wire.CloneVT() }

// ReassignOwners is the internal command that assigns new owners to existing tables.
type ReassignOwners struct {
	// tables holds distinct non-nil table UUIDs sorted by their bytes; it is empty only for the zero ReassignOwners.
	tables immutable.Slice[TableID]
}

// NewReassignOwners validates a nonempty set of non-nil table UUIDs and sorts it by its bytes, which is also the order
// of their canonical text.
func NewReassignOwners(ctx context.Context, tables []TableID) (ReassignOwners, error) {
	if err := ctx.Err(); err != nil {
		return ReassignOwners{}, boundaryError(ctx, err)
	}
	owned := slices.Clone(tables)
	slices.SortFunc(owned, TableID.Compare)
	if len(owned) == 0 {
		return ReassignOwners{}, errors.ErrInvalidArgument(ctx, errors.New("ReassignOwners names no table"))
	}
	for i, t := range owned {
		if t.IsZero() {
			return ReassignOwners{}, errors.ErrInvalidArgument(ctx, errors.New("ReassignOwners table is the nil UUID"))
		}
		if i > 0 && owned[i-1] == t {
			return ReassignOwners{}, errors.ErrInvalidArgument(ctx, errors.New("ReassignOwners repeats a table"))
		}
	}
	return ReassignOwners{tables: immutable.NewSlice(owned)}, nil
}

// Tables returns the sorted table UUIDs.
func (r ReassignOwners) Tables() immutable.Slice[TableID] { return r.tables }

// RecoverGeneration is the internal command that activates the successor generation an authorization names.
type RecoverGeneration struct {
	// authorization is the recovery authorization's location and digest, without a Size; its Location is empty only
	// for the zero RecoverGeneration.
	authorization ObjectRef
}

// NewRecoverGeneration validates the exact immutable recovery authorization reference. Its location's scope and
// layout are the catalog's check. Every SHA-256, including all zeros, is a representable digest.
func NewRecoverGeneration(ctx context.Context, authorization ObjectRef) (RecoverGeneration, error) {
	if authorization.Location == "" || !utf8.ValidString(authorization.Location) {
		return RecoverGeneration{}, errors.ErrInvalidArgument(ctx, errors.New("RecoverGeneration authorization reference is incomplete"))
	}
	return RecoverGeneration{authorization: ObjectRef{Location: authorization.Location, Digest: authorization.Digest}}, nil
}

// Authorization returns the recovery authorization reference.
func (r RecoverGeneration) Authorization() ObjectRef { return r.authorization }

// Compact is the internal command that rewrites one table's data without changing its logical contents.
type Compact struct {
	// table is the UUID of the table to compact; it is zero only for the zero Compact.
	table TableID
}

// NewCompact validates a non-nil table UUID.
func NewCompact(ctx context.Context, table TableID) (Compact, error) {
	if table.IsZero() {
		return Compact{}, errors.ErrInvalidArgument(ctx, errors.New("Compact table is the nil UUID"))
	}
	return Compact{table: table}, nil
}

// Table returns the table UUID.
func (c Compact) Table() TableID { return c.table }

// Expire is the internal command that expires one table's Iceberg snapshots, keeping the retained ones.
type Expire struct {
	// table is the UUID of the table whose snapshots expire; it is zero only for the zero Expire.
	table TableID
	// retained holds the distinct Iceberg snapshot IDs to keep, in ascending order; it is empty only for the zero
	// Expire.
	retained immutable.Slice[int64]
}

// MaxExpirationSnapshots bounds the native snapshot inventory supported by expiration and its explicit retain set.
const MaxExpirationSnapshots = 4096

// NewExpire copies and sorts a nonempty set of distinct positive Iceberg snapshot IDs for a non-nil table UUID.
// It refuses more than [MaxExpirationSnapshots] IDs before copying. It does not check whether the snapshots exist.
func NewExpire(ctx context.Context, table TableID, retained []int64) (Expire, error) {
	if err := ctx.Err(); err != nil {
		return Expire{}, boundaryError(ctx, err)
	}
	if table.IsZero() {
		return Expire{}, errors.ErrInvalidArgument(ctx, errors.New("Expire table is the nil UUID"))
	}
	if len(retained) > MaxExpirationSnapshots {
		return Expire{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("expiration retain set exceeds the supported snapshot inventory"), errors.ErrPermanent))
	}
	owned := slices.Clone(retained)
	slices.Sort(owned)
	if len(owned) == 0 {
		return Expire{}, errors.ErrInvalidArgument(ctx, errors.New("Expire retains no snapshot"))
	}
	if owned[0] <= 0 {
		return Expire{}, errors.ErrInvalidArgument(ctx, errors.New("Expire requires positive retained snapshot IDs"))
	}
	for i := 1; i < len(owned); i++ {
		if owned[i-1] == owned[i] {
			return Expire{}, errors.ErrInvalidArgument(ctx, errors.New("Expire repeats a retained snapshot"))
		}
	}
	return Expire{table: table, retained: immutable.NewSlice(owned)}, nil
}

// Table returns the table UUID.
func (e Expire) Table() TableID { return e.table }

// Retained returns the retained Iceberg snapshot IDs in ascending order.
func (e Expire) Retained() immutable.Slice[int64] { return e.retained }

// FrozenCommand is one validated, normalized command bound to the principal that requested it, its exact idempotency
// key and its requested absolute deadline. It is immutable: its accessors return copies. The zero FrozenCommand is
// invalid.
type FrozenCommand struct {
	// principal is the validated principal the command is bound to.
	principal Principal
	// key is the exact nonempty idempotency key, which with principal names the command's transaction.
	key string
	// deadline is the requested absolute deadline in UTC. Only its representation is checked: admission relates it to
	// the clock and bounds the admitted deadline by it.
	deadline time.Time
	// command is the frozen command; it is unset only for the zero FrozenCommand.
	command Command
}

// FreezeExecute binds a frozen Execute request, whose own principal, key and deadline it uses.
func FreezeExecute(ctx context.Context, request Request) (FrozenCommand, error) {
	if request.wire == nil {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, errors.New("request is not frozen"))
	}
	var c Command
	c.SetRequest(request)
	return FrozenCommand{
		principal: request.principal,
		key:       request.wire.GetIdempotencyKey(),
		deadline:  request.wire.GetDeadline().AsTime(),
		command:   c,
	}, nil
}

// FreezeReplaceGrants validates and normalizes an administrative grant replacement for principal.
func FreezeReplaceGrants(ctx context.Context, principal Principal, wire *admin.ReplaceGrantsRequest) (FrozenCommand, error) {
	return freezeGrants(ctx, principal, wire, 0)
}

// FreezeBoundedGrants refuses a grant replacement larger than bytes before cloning it. Structural limits and
// normalization are the same as for [FreezeReplaceGrants]. A successful freeze grants no permission.
func FreezeBoundedGrants(ctx context.Context, p Principal, wire *admin.ReplaceGrantsRequest, bytes int64) (FrozenCommand, error) {
	if bytes <= 0 {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, errors.New("positive grant request byte limit required"))
	}
	return freezeGrants(ctx, p, wire, bytes)
}

// freezeGrants checks the graph, size and identities before cloning. It sorts only the owned grant list
// and withholds the command if cancellation is observed after normalization.
func freezeGrants(ctx context.Context, principal Principal, wire *admin.ReplaceGrantsRequest, bytes int64) (FrozenCommand, error) {
	if err := prewalk(ctx, wire.ProtoReflect()); err != nil {
		return FrozenCommand{}, boundaryError(ctx, err)
	}
	if bytes > 0 && int64(wire.SizeVT()) > bytes {
		return FrozenCommand{}, requestLimit(ctx)
	}
	if err := cmp.Or(validPrincipal(principal), validControlIdentity(wire.GetIdentity())); err != nil {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, err)
	}
	owned, err := ownValidated(ctx, wire, func(r *admin.ReplaceGrantsRequest) error { return normalizeGrants(r.GetGrants()) })
	if err != nil {
		return FrozenCommand{}, err
	}
	var c Command
	c.SetReplaceGrants(ReplaceGrants{wire: owned})
	return controlCommand(principal, owned.GetIdentity(), c), nil
}

// FreezeAddMember validates an administrative request to add a voter for principal.
func FreezeAddMember(ctx context.Context, principal Principal, wire *admin.AddMemberRequest) (FrozenCommand, error) {
	owned, err := freeze(ctx, wire, func(r *admin.AddMemberRequest) error {
		return cmp.Or(validPrincipal(principal), validControlIdentity(r.GetIdentity()), validNewMember(r.GetMember()))
	})
	if err != nil {
		return FrozenCommand{}, err
	}
	var c Command
	c.SetAddMember(AddMember{wire: owned})
	return controlCommand(principal, owned.GetIdentity(), c), nil
}

// FreezeDrainMember validates an administrative request to drain a node for principal.
func FreezeDrainMember(ctx context.Context, principal Principal, wire *admin.DrainMemberRequest) (FrozenCommand, error) {
	owned, err := freeze(ctx, wire, func(r *admin.DrainMemberRequest) error {
		return cmp.Or(validPrincipal(principal), validControlIdentity(r.GetIdentity()), validNodeID(r.GetNodeId()))
	})
	if err != nil {
		return FrozenCommand{}, err
	}
	var c Command
	c.SetDrainMember(DrainMember{wire: owned})
	return controlCommand(principal, owned.GetIdentity(), c), nil
}

// FreezeRemoveMember validates an administrative request to remove a node for principal.
func FreezeRemoveMember(ctx context.Context, principal Principal, wire *admin.RemoveMemberRequest) (FrozenCommand, error) {
	owned, err := freeze(ctx, wire, func(r *admin.RemoveMemberRequest) error {
		return cmp.Or(validPrincipal(principal), validControlIdentity(r.GetIdentity()), validNodeID(r.GetNodeId()))
	})
	if err != nil {
		return FrozenCommand{}, err
	}
	var c Command
	c.SetRemoveMember(RemoveMember{wire: owned})
	return controlCommand(principal, owned.GetIdentity(), c), nil
}

// InternalArgs is an internal command and the identity it runs under.
type InternalArgs struct {
	// Principal is the valid principal the internal command is bound to.
	Principal Principal
	// Key is the exact nonempty idempotency key.
	Key string
	// Deadline is the requested absolute deadline, a time representable by a protobuf timestamp.
	Deadline time.Time
	// Command holds a ReassignOwners, RecoverGeneration, Compact or Expire built by its constructor.
	Command Command
}

// FreezeInternal binds an internal command.
func FreezeInternal(ctx context.Context, args InternalArgs) (FrozenCommand, error) {
	if err := validPrincipal(args.Principal); err != nil {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, err)
	}
	if err := validKey(args.Key); err != nil {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, err)
	}
	if timestamppb.New(args.Deadline).CheckValid() != nil {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, errors.New("deadline is not a valid protobuf timestamp"))
	}
	c := args.Command
	var ok bool
	switch c.Type() {
	case CommandTypeReassignOwners:
		ok = c.ReassignOwners().tables.Len() > 0
	case CommandTypeRecoverGeneration:
		ok = c.RecoverGeneration().authorization.Location != ""
	case CommandTypeCompact:
		ok = !c.Compact().table.IsZero()
	case CommandTypeExpire:
		ok = c.Expire().retained.Len() > 0
	}
	if !ok {
		return FrozenCommand{}, errors.ErrInvalidArgument(ctx, errors.New("internal command is not a constructed internal operation"))
	}
	return FrozenCommand{principal: args.Principal, key: args.Key, deadline: args.Deadline.UTC(), command: c}, nil
}

func controlCommand(principal Principal, identity *admin.ControlIdentity, c Command) FrozenCommand {
	return FrozenCommand{
		principal: principal,
		key:       identity.GetIdempotencyKey(),
		deadline:  identity.GetDeadline().AsTime(),
		command:   c,
	}
}

// Principal returns the principal the command is bound to.
func (f FrozenCommand) Principal() Principal { return f.principal }

// Key returns the exact idempotency key.
func (f FrozenCommand) Key() string { return f.key }

// Deadline returns the requested absolute deadline in UTC.
func (f FrozenCommand) Deadline() time.Time { return f.deadline }

// Command returns the command.
func (f FrozenCommand) Command() Command { return f.command }

// Valid reports whether f was built by a Freeze function.
func (f FrozenCommand) Valid() bool { return f.key != "" && f.command.Type() != CommandTypeNotSet }

// Kind returns the request kind K, or "" for the zero FrozenCommand.
func (f FrozenCommand) Kind() string {
	switch f.command.Type() {
	case CommandTypeRequest:
		return KindExecute
	case CommandTypeReplaceGrants:
		return KindReplaceGrants
	case CommandTypeAddMember:
		return KindAddMember
	case CommandTypeDrainMember:
		return KindDrainMember
	case CommandTypeRemoveMember:
		return KindRemoveMember
	case CommandTypeReassignOwners:
		return KindReassignOwners
	case CommandTypeRecoverGeneration:
		return KindRecoverGeneration
	case CommandTypeCompact:
		return KindCompact
	case CommandTypeExpire:
		return KindExpire
	}
	return ""
}

// Mode returns the command's execution mode. Only an Execute request with an empty declared write set is a durable
// read; every other command may publish.
func (f FrozenCommand) Mode() ExecutionMode {
	switch f.command.Type() {
	case CommandTypeNotSet:
		return ModeUnknown
	case CommandTypeRequest:
		if len(f.command.Request().wire.GetWriteSet()) == 0 {
			return ModeReadOnly
		}
	}
	return ModePublication
}

// Normalized returns a new copy of the command's semantic request projection, whose canonical encoding a request
// digest binds: the validated, normalized request without its idempotency key. Public and administrative requests
// keep their requested deadline in place; an internal command is an iceflow.command.InternalCommand. It returns nil
// for the zero FrozenCommand.
func (f FrozenCommand) Normalized() proto.Message {
	c := f.command
	switch c.Type() {
	case CommandTypeRequest:
		w := c.Request().Wire()
		w.IdempotencyKey = ""
		return w
	case CommandTypeReplaceGrants:
		w := c.ReplaceGrants().Wire()
		w.Identity.IdempotencyKey = ""
		return w
	case CommandTypeAddMember:
		w := c.AddMember().Wire()
		w.Identity.IdempotencyKey = ""
		return w
	case CommandTypeDrainMember:
		w := c.DrainMember().Wire()
		w.Identity.IdempotencyKey = ""
		return w
	case CommandTypeRemoveMember:
		w := c.RemoveMember().Wire()
		w.Identity.IdempotencyKey = ""
		return w
	}
	w := &command.InternalCommand{Version: 1, RequestedDeadline: timestamppb.New(f.deadline)}
	switch c.Type() {
	case CommandTypeReassignOwners:
		var tables []string
		for _, t := range c.ReassignOwners().tables.All() {
			tables = append(tables, t.String())
		}
		w.Operation = &command.InternalCommand_ReassignOwners{ReassignOwners: &command.ReassignOwners{TableUuids: tables}}
	case CommandTypeRecoverGeneration:
		ref := c.RecoverGeneration().authorization
		w.Operation = &command.InternalCommand_RecoverGeneration{RecoverGeneration: &command.RecoverGeneration{
			Authorization: &storage.Ref{Location: ref.Location, Sha256: fmt.Sprintf("%x", ref.Digest[:])},
		}}
	case CommandTypeCompact:
		w.Operation = &command.InternalCommand_Compact{Compact: &command.Compact{TableUuid: c.Compact().table.String()}}
	case CommandTypeExpire:
		e := c.Expire()
		w.Operation = &command.InternalCommand_Expire{Expire: &command.Expire{
			TableUuid: e.table.String(), RetainedSnapshotIds: e.retained.Copy(),
		}}
	default:
		return nil
	}
	return w
}

func validKey(key string) error {
	if key == "" || !utf8.ValidString(key) {
		return errors.New("idempotency key is not nonempty valid UTF-8")
	}
	return nil
}

func validControlIdentity(id *admin.ControlIdentity) error {
	if id == nil {
		return errors.New("control identity is missing")
	}
	if err := validKey(id.GetIdempotencyKey()); err != nil {
		return err
	}
	if id.GetDeadline() == nil || id.GetDeadline().CheckValid() != nil {
		return errors.New("deadline is missing or not a valid protobuf timestamp")
	}
	return nil
}

func validNodeID(id string) error {
	if id == "" || !utf8.ValidString(id) || strings.ContainsFunc(id, isControl) {
		return errors.New("node ID is not nonempty printable UTF-8")
	}
	return nil
}

func isControl(r rune) bool { return r < 0x20 || r == 0x7f }

func validNewMember(m *admin.Member) error {
	switch {
	case m == nil:
		return errors.New("member is missing")
	case validNodeID(m.GetNodeId()) != nil:
		return validNodeID(m.GetNodeId())
	case !canonicalUUID(m.GetProcessIncarnation()):
		return errors.New("member process incarnation is not a canonical non-nil UUID")
	case m.GetReplicaId() == 0:
		return errors.New("member replica ID is zero")
	case m.GetEndpoint() == "" || m.GetRaftEndpoint() == "":
		return errors.New("member endpoints are missing")
	case m.GetWeight() == 0:
		return errors.New("member weight is zero")
	case m.GetGeneration() != "" || m.GetState() != admin.MemberState_MEMBER_STATE_UNSPECIFIED:
		return errors.New("member generation and state are server-owned")
	}
	return nil
}

// normalizeGrants validates one grant set and sorts its principals, rejecting a repeated principal.
func normalizeGrants(g *admin.GrantSet) error {
	switch v := g.GetGrants().(type) {
	case *admin.GrantSet_TableAcl:
		if err := validTable(v.TableAcl.GetTable()); err != nil {
			return err
		}
		for _, grant := range v.TableAcl.GetGrants() {
			if err := validWirePrincipal(grant.GetPrincipal()); err != nil {
				return err
			}
			if _, ok := pb.TablePermission_name[int32(grant.GetPermission())]; !ok || grant.GetPermission() == pb.TablePermission_TABLE_PERMISSION_UNSPECIFIED {
				return errors.New("grant permission is unspecified or unknown")
			}
		}
		slices.SortFunc(v.TableAcl.Grants, func(a, b *pb.Grant) int { return comparePrincipals(a.GetPrincipal(), b.GetPrincipal()) })
		for i := 1; i < len(v.TableAcl.Grants); i++ {
			if comparePrincipals(v.TableAcl.Grants[i-1].GetPrincipal(), v.TableAcl.Grants[i].GetPrincipal()) == 0 {
				return errors.New("grant set repeats a principal")
			}
		}
		return nil
	case *admin.GrantSet_NamespaceCreate:
		if !validIdentifier(v.NamespaceCreate.GetNamespace()) {
			return errors.New("namespace is missing or malformed")
		}
		return normalizePrincipals(v.NamespaceCreate.Principals)
	case *admin.GrantSet_TableRestore:
		return cmp.Or(validTable(v.TableRestore.GetTable()), normalizePrincipals(v.TableRestore.Principals))
	case *admin.GrantSet_TableReferences:
		return cmp.Or(validTable(v.TableReferences.GetTable()), normalizePrincipals(v.TableReferences.Principals))
	}
	return errors.New("grant set is unset")
}

func normalizePrincipals(principals []*pb.Principal) error {
	for _, p := range principals {
		if err := validWirePrincipal(p); err != nil {
			return err
		}
	}
	slices.SortFunc(principals, comparePrincipals)
	for i := 1; i < len(principals); i++ {
		if comparePrincipals(principals[i-1], principals[i]) == 0 {
			return errors.New("principal set repeats a principal")
		}
	}
	return nil
}

func validWirePrincipal(p *pb.Principal) error {
	if p == nil {
		return errors.New("principal is missing")
	}
	return validPrincipal(wirePrincipal(p))
}

func comparePrincipals(a, b *pb.Principal) int {
	return cmp.Or(
		strings.Compare(a.GetProvider(), b.GetProvider()),
		strings.Compare(a.GetTenantId(), b.GetTenantId()),
		strings.Compare(a.GetSubjectId(), b.GetSubjectId()),
	)
}
