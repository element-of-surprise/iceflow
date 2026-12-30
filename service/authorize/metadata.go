package authorize

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// selection holds one observed record and whether it can also serve as the current grant view.
type selection struct {
	snapshot model.ImCatalogSnapshot
	record   model.ObjectKey
	current  bool
}

// selectedSnapshot selects the current head by default or a named committed ancestor, retaining its exact record key.
// A catalog error stands; cancellation observed after a successful read discards the selection.
func (p *Policy) selectedSnapshot(ctx context.Context, sel *pb.SnapshotSelection) (selection, error) {
	id, err := model.SelectedSnapshotID(ctx, sel)
	if err != nil {
		return selection{}, err
	}
	var selected selection
	if !id.IsZero() {
		snapshot, record, err := p.catalog.AtRecord(ctx, id)
		if err != nil {
			return selection{}, err
		}
		selected = selection{snapshot: snapshot, record: record}
	} else {
		view, err := p.current(ctx)
		if err != nil {
			return selection{}, err
		}
		ref := view.Pointer.Snapshot
		selected = selection{snapshot: view.Snapshot, record: model.NewObjectKey(ref.Location, ref.Digest), current: true}
	}
	if err := ctx.Err(); err != nil {
		return selection{}, err
	}
	return selected, nil
}

// TableSelection binds one table entry to the exact catalog bytes from which it was selected. It is not a pin.
type TableSelection struct {
	// Table is the selected immutable entry.
	Table model.ImTable
	// Snapshot identifies the selected catalog snapshot.
	Snapshot model.SnapshotID
	// Record identifies that snapshot's exact location and byte digest.
	Record model.ObjectKey
}

// ReadTable selects the immutable entry and record, requiring a current read grant on the stable table UUID.
// A current selection uses its own entry. A historical selection reads a fresh current view; a matching name
// and UUID locate the grant directly, otherwise the stable UUID is sought under any current name.
// It does not protect any object: the caller must pin this snapshot and source before fetching metadata.
func (p *Policy) ReadTable(ctx context.Context, req *pb.DescribeTableRequest) (TableSelection, error) {
	caller, err := auth.Principal(ctx)
	if err != nil {
		return TableSelection{}, err
	}
	name := tableName(req.GetTable())
	if err := validateTableName(ctx, name); err != nil {
		return TableSelection{}, err
	}
	sel, err := p.selectedSnapshot(ctx, req.GetSnapshot())
	if err != nil {
		return TableSelection{}, err
	}
	table, ok := sel.snapshot.GetTables().Get(name)
	if !ok {
		return TableSelection{}, notFound(ctx, "table is not in the selected catalog")
	}
	grant := table
	if !sel.current {
		view, loadErr := p.current(ctx)
		if loadErr != nil {
			return TableSelection{}, loadErr
		}
		grant, ok = view.Snapshot.GetTables().Get(name)
		if !ok || grant.GetID() != table.GetID() {
			grant, err = locateID(ctx, view.Snapshot, table.GetID())
			if err != nil {
				return TableSelection{}, err
			}
		}
	}
	if err := readEntry(ctx, grant, caller, p.rules.hasAdmin(caller)); err != nil {
		return TableSelection{}, err
	}
	if sel.record.Location() == "" {
		return TableSelection{}, errors.E(ctx, errors.CatStorage, errors.TypeCorruptMetadata,
			errors.Join(errors.New("selected catalog record has no location"), errors.ErrPermanent))
	}
	return TableSelection{Table: table, Snapshot: sel.snapshot.GetID(), Record: sel.record}, nil
}

// InspectSnapshot returns only the selected snapshot's catalog identity, sequence and commit time for an
// authenticated caller. It neither discloses table contents nor registers a pin for a later read.
func (p *Policy) InspectSnapshot(ctx context.Context, req *pb.InspectSnapshotRequest) (*pb.InspectSnapshotResponse, error) {
	if _, err := auth.Principal(ctx); err != nil {
		return nil, err
	}
	if req == nil {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("snapshot inspection requires a request"))
	}
	sel, err := p.selectedSnapshot(ctx, req.GetSnapshot())
	if err != nil {
		return nil, err
	}
	snap := sel.snapshot
	return &pb.InspectSnapshotResponse{Snapshot: &pb.SnapshotInfo{Id: snap.GetID().String(), ParentId: snap.GetParentID().String(),
		Sequence: snap.GetSequence(), CommittedAt: timestamppb.New(snap.GetCommittedAt())}}, nil
}

// ResolveOwner returns the published routing hint from the same current snapshot that grants the caller READ or
// WRITE (or the deployment administrator exception). It checks the caller and table name before any catalog read.
// Cancellation observed after a successful catalog read or after checking the grant discards the hint; a catalog failure stands.
// A hint does not assert that the owner is active or authorize writes.
func (p *Policy) ResolveOwner(ctx context.Context, name model.TableName) (model.Owner, error) {
	caller, err := auth.Principal(ctx)
	if err != nil {
		return model.Owner{}, err
	}
	if err := validateTableName(ctx, name); err != nil {
		return model.Owner{}, err
	}
	view, err := p.current(ctx)
	if err != nil {
		return model.Owner{}, err
	}
	t, err := lookup(ctx, &view.Snapshot, name)
	if err != nil {
		return model.Owner{}, err
	}
	if !p.rules.hasAdmin(caller) && !hasGrant(&t, caller, dataAccess) {
		return model.Owner{}, errors.ErrUnauthorized(ctx, errors.New("table access is required"))
	}
	if err := ctx.Err(); err != nil {
		return model.Owner{}, err
	}
	return t.GetOwner(), nil
}

// dataAccess reports whether a stored table permission grants either kind of data access for an owner hint.
func dataAccess(perm pb.TablePermission) bool {
	return readable(perm) || writable(perm)
}
