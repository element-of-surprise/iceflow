package model

import (
	"slices"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// RestoreSelection identifies one requested replacement, not a verified historical source.
type RestoreSelection struct {
	// Name is the operation's table and one of the declared write names.
	Name TableName
	// Table is the requested stable table UUID, which must also match both catalog versions.
	Table TableID
	// Source is the exact requested catalog snapshot, not an Iceberg snapshot or an instruction to follow latest.
	Source SnapshotID
}

// VisitRestores visits only restore operations, in their original positions in a frozen request, without copying
// other operations or lending mutable protobufs. A callback error stops the walk and is returned unchanged.
// Cancellation stops further visits. A selection identifies requested inputs, not verified restore roots.
func (r Request) VisitRestores(ctx context.Context, visit func(int, RestoreSelection) error) error {
	if r.wire == nil || visit == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("restore walk requires a frozen request and a visitor"))
	}
	for i, op := range r.wire.GetOperations() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if restore := op.GetRestore(); restore != nil {
			s, err := restoreSelection(ctx, restore)
			if err != nil {
				return err
			}
			if err := visit(i, s); err != nil {
				return err
			}
		}
	}
	return ctx.Err()
}

// restoreSelection projects a frozen restore operation to value-owned identities without inspecting other operations.
func restoreSelection(ctx context.Context, restore *pb.Restore) (RestoreSelection, error) {
	id, err := ParseTableID(ctx, restore.SourceTableUuid)
	if err != nil {
		return RestoreSelection{}, err
	}
	source, err := ParseSnapshotID(ctx, restore.SourceSnapshotId)
	if err != nil {
		return RestoreSelection{}, err
	}
	t := restore.GetTable()
	return RestoreSelection{Name: NewTableName(t.GetNamespace(), t.GetName()), Table: id, Source: source}, nil
}

// RestoreSelections projects a strict restore-only request without copying unrelated operations or results.
// It requires one restore for each distinct declared write, no declared reads or results, and at most limit
// operations. The returned slice is caller-owned and in operation order. No partial result escapes a refusal.
func (r Request) RestoreSelections(ctx context.Context, limit int) ([]RestoreSelection, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if limit < 1 {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("restore selection limit must be positive"))
	}
	w := r.wire
	ops, writes := w.GetOperations(), w.GetWriteSet()
	unsupported := func() error {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(errors.New("expected one restore per declared writer and no other work"), errors.ErrPermanent))
	}
	if len(ops) == 0 || ops[0].GetRestore() == nil || len(ops) != len(writes) || len(w.GetReadSet()) != 0 || len(w.GetResults()) != 0 {
		return nil, unsupported()
	}
	if len(ops) > limit {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("restore selection exceeds its bound"), errors.ErrPermanent))
	}
	seen := make([]bool, len(writes))
	out := make([]RestoreSelection, 0, len(ops))
	for _, op := range ops {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		restore := op.GetRestore()
		t := restore.GetTable()
		if t == nil {
			return nil, unsupported()
		}
		i, ok := slices.BinarySearchFunc(writes, t, compareTables)
		if !ok || seen[i] {
			return nil, unsupported()
		}
		seen[i] = true
		selection, err := restoreSelection(ctx, restore)
		if err != nil {
			return nil, err
		}
		out = append(out, selection)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
