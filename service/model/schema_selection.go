package model

import pb "github.com/element-of-surprise/iceflow/proto"

// SingleSchemaEdit projects one ADD, DROP, RENAME, REORDER or PROMOTE from a frozen request whose sole operation changes
// its only declared writer. There must be exactly one change, no explicit reads and no results. The returned
// protobuf belongs to the caller. Success establishes request shape, not native type compatibility or authority.
func (r Request) SingleSchemaEdit() (TableName, *pb.SchemaChange, bool) {
	name, edits, ok := r.schemaEdits(1)
	if !ok {
		return TableName{}, nil, false
	}
	return name, edits[0], true
}

// SchemaEdits returns owned copies of a sole writer's single supported change or two to 64 edits (renames,
// and complete reorders, in request order) within one EvolveSchema. Like [Request.SingleSchemaEdit], it
// rejects explicit reads and requested results.
// It does not resolve targets or validate intermediate names against a native schema.
func (r Request) SchemaEdits() (TableName, []*pb.SchemaChange, bool) {
	return r.schemaEdits(64)
}

// SchemaEditTarget selects the same request shape as [Request.SchemaEdits] but returns only the target name,
// without cloning field declarations or reorder lists. It does not resolve or authorize the writer.
func (r Request) SchemaEditTarget() (TableName, bool) {
	e := r.selectedEvolution(64)
	if e == nil {
		return TableName{}, false
	}
	return NewTableName(e.Table.Namespace, e.Table.Name), true
}

// schemaEdits checks shape and the bound before copying changes from the frozen request.
func (r Request) schemaEdits(limit int) (TableName, []*pb.SchemaChange, bool) {
	e := r.selectedEvolution(limit)
	if e == nil {
		return TableName{}, nil, false
	}
	edits := make([]*pb.SchemaChange, len(e.Changes))
	for i, c := range e.Changes {
		edits[i] = c.CloneVT()
	}
	return NewTableName(e.Table.Namespace, e.Table.Name), edits, true
}

// selectedEvolution borrows a shape-checked evolution from a frozen request. Its result must not escape or change.
func (r Request) selectedEvolution(limit int) *pb.EvolveSchema {
	w := r.wire
	if len(w.GetOperations()) != 1 || len(w.GetWriteSet()) != 1 || len(w.GetReadSet()) != 0 || len(w.GetResults()) != 0 {
		return nil
	}
	e := w.Operations[0].GetEvolve()
	if e.GetTable() == nil || compareTables(w.WriteSet[0], e.Table) != 0 || len(e.Changes) == 0 || len(e.Changes) > limit {
		return nil
	}
	for _, c := range e.Changes {
		if len(e.Changes) > 1 && c.GetRename() == nil && c.GetReorder() == nil {
			return nil
		}
		switch c.GetChange().(type) {
		case *pb.SchemaChange_Add, *pb.SchemaChange_DropFieldId, *pb.SchemaChange_Rename, *pb.SchemaChange_Reorder, *pb.SchemaChange_Promote:
		default:
			return nil
		}
	}
	return e
}
