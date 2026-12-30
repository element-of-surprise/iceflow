package catalog

import (
	"fmt"
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// PinTableRead admits a fresh first read-only attempt over exactly one existing table. The declaration,
// operation and post-operation result must all name the same table; no caller-supplied plan or digest is
// accepted. It authenticates before resolving the name, derives the table and graph digests from the verified
// current catalog, and requires exactly that base again at ordinary durable pin admission. A changed head is
// a refusal, not an instruction to rebind a name or retry an identity. The caller owes completion or release.
func (s *Store) PinTableRead(ctx context.Context, id Identity, a IdentityArgs) (Pinned, error) {
	return s.pinDeclaredRead(ctx, id, a, false)
}

// PinJoinedRead admits a fresh durable read on two declared tables, or one declared table under two distinct
// explicit aliases, in one authenticated base. A self-join contributes one source to the grant check and pin.
// Both queries must have the same direct join, and no writes. This operation binds sources and checks grants,
// not the evaluability of the projections or predicate. A successful caller owes completion or release and must
// still protect each data read and check access before delivery. No byte access or query execution occurs here.
func (s *Store) PinJoinedRead(ctx context.Context, id Identity, a IdentityArgs) (Pinned, error) {
	return s.pinDeclaredRead(ctx, id, a, true)
}

// JoinedReadSources returns the two input names in join order (equal for a self-join) only for one read-only operation and result
// with identical direct joins. It examines but does not retain or modify the request; it checks
// neither catalog access nor expression types.
func JoinedReadSources(w *pb.ExecuteTransactionRequest) ([2]model.TableName, bool) {
	return model.JoinedReadSources(w)
}

// pinDeclaredRead derives every read dependency from the same head and refuses a different base at pin admission.
func (s *Store) pinDeclaredRead(ctx context.Context, id Identity, a IdentityArgs, joined bool) (Pinned, error) {
	var none Pinned
	cmd := a.Command
	command := cmd.Command()
	if !cmd.Valid() || command.Type() != model.CommandTypeRequest || cmd.Mode() != model.ModeReadOnly || id.Existing || id.Attempt != 0 {
		return none, unsupported(ctx, "table pin requires a fresh read-only request")
	}
	_, _, names, ok := command.Request().ProjectionRead()
	if !ok || names[0] == (model.TableName{}) || (names[1] != (model.TableName{})) != joined {
		return none, unsupported(ctx, "query and result must match the requested table pin profile")
	}
	if err := s.begin(ctx); err != nil {
		return none, err
	}
	defer s.end()
	if err := s.prove(ctx, a.Credential, cmd.Principal()); err != nil {
		return none, err
	}
	v, err := s.current(ctx)
	if err != nil {
		return none, err
	}
	tables := v.view.Snapshot.GetTables()
	bindings := make(map[model.TableName]model.TableID, len(names))
	ids := make([]model.TableID, 0, len(names))
	for _, name := range names {
		if _, bound := bindings[name]; bound || name == (model.TableName{}) {
			continue
		}
		t, ok := tables.Get(name)
		if !ok {
			return none, errors.ErrUnauthorized(ctx, errors.New("read access is not granted to every declared source"))
		}
		bindings[name] = t.GetID()
		ids = append(ids, t.GetID())
	}
	slices.SortFunc(ids, model.TableID.Compare)
	src := immutable.NewSlice(ids)
	if err := s.args.Dependencies.Access.CheckRead(ctx, ReadCheck{Principal: cmd.Principal(), Sources: src, Current: v.view.Snapshot}); err != nil {
		return none, err
	}
	states, err := statesOf(ctx, tables)
	if err != nil {
		return none, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, fmt.Errorf("table read base: %w", err))
	}
	defs := make(map[model.TableID]model.Digest, len(ids))
	for _, id := range ids {
		defs[id] = states.constraints[id]
	}
	plan := ExecutionPlan{Bindings: immutable.NewMap(bindings),
		ConstraintGraph: states.graph, Sets: model.EffectiveSets{Reads: src,
			Definitions: immutable.NewMap(defs)}}
	p, err := s.pinning(ctx, PinArgs{Kind: PinDurableRead, Identity: &id, Command: cmd, Plan: &plan,
		Sources: src, Credential: a.Credential, Deadline: a.Deadline})
	if err != nil {
		return none, err
	}
	p.exact = &exactBase{snapshot: v.view.Snapshot.GetID(), generation: v.view.Snapshot.GetGeneration(), record: v.view.Pointer.Snapshot}
	return s.pin(ctx, &p)
}
