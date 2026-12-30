package model

import pb "github.com/element-of-surprise/iceflow/proto"

// UpdateDeleteTargets selects one through 64 UPDATEs and DELETEs on one or two distinct declared writers, with
// no declared reads or results. Every writer must be targeted. The caller owns both slices, in frozen write-set
// order, with one entry per distinct target of that operation kind. No expressions are copied or evaluated.
// This metadata projection loses statement order and is not an execution plan or authorization.
func (r Request) UpdateDeleteTargets() (updates, deletes []TableName, ok bool) {
	updates, deletes, _, ok = r.editTargets(updatesAndDeletes)
	return updates, deletes, ok
}

// InlineEditTargets selects the same declarations and operation bound as [Request.UpdateDeleteTargets] but also
// accepts inline APPENDs of at most 4096 rows and 4 MiB each. Each caller-owned slice names only targets of that
// operation kind, including empty batches; failure returns no subsets. It copies no expressions or rows and does
// not bind schemas, validate constraints, preserve execution order or authorize a write.
func (r Request) InlineEditTargets() (updates, deletes, appends []TableName, ok bool) {
	return r.editTargets(inlineAppends)
}

// QueryEditTargets selects the per-operation-kind targets of [Request.QueryAppendSequence] or [Request.PairQueryAppend],
// excluding mode changes. Every declared reader is a scanned target of the same sequence. The returned slices have
// the same ownership and order as [Request.InlineEditTargets]; they establish neither statement order nor access.
func (r Request) QueryEditTargets() (updates, deletes, appends []TableName, ok bool) {
	if r.sequenceTarget(queryAppends) == nil {
		if _, _, pair := r.PairQueryAppend(); !pair {
			return nil, nil, nil, false
		}
	}
	return r.editTargets(queryAppends)
}

// editTargets inventories distinct (operation kind, writer) pairs. For queryAppends the caller must first bind
// all query sources and check inline batch bounds through the one- or two-writer query selector.
func (r Request) editTargets(profile sequenceProfile) (updates, deletes, appends []TableName, ok bool) {
	writes, ops := r.wire.GetWriteSet(), r.wire.GetOperations()
	if len(writes) < 1 || len(writes) > 2 || len(ops) < 1 || len(ops) > 64 ||
		profile != queryAppends && len(r.wire.GetReadSet()) != 0 || len(r.wire.GetResults()) != 0 ||
		len(writes) == 2 && compareTables(writes[0], writes[1]) == 0 {
		return nil, nil, nil, false
	}
	var up, del, ins [2]bool
	for _, op := range ops {
		target, used := op.GetUpdate().GetTable(), &up
		if target == nil {
			target, used = op.GetDelete().GetTable(), &del
		}
		if edit := op.GetAppend(); edit != nil && (profile == queryAppends || profile == inlineAppends && boundedInline(edit.GetSource().GetRows())) {
			target, used = edit.GetTable(), &ins
		}
		switch {
		case target == nil:
			return nil, nil, nil, false
		case compareTables(target, writes[0]) == 0:
			used[0] = true
		case len(writes) == 2 && compareTables(target, writes[1]) == 0:
			used[1] = true
		default:
			return nil, nil, nil, false
		}
	}
	for i, w := range writes {
		if !up[i] && !del[i] && !ins[i] {
			return nil, nil, nil, false
		}
		name := NewTableName(w.Namespace, w.Name)
		if up[i] {
			updates = append(updates, name)
		}
		if del[i] {
			deletes = append(deletes, name)
		}
		if ins[i] {
			appends = append(appends, name)
		}
	}
	return updates, deletes, appends, true
}

// PairQueryAppend selects 2 through 64 operations targeting both writers, including at least one query APPEND.
// Each scan reads one explicitly declared writer, which may be its own destination. Every writer must be targeted
// but need not be scanned. Reciprocal copies need no other edit.
// No unused reader or third table is accepted.
// Results are unsupported. Direct scans use [Request.SingleQueryMerge]'s page rules; source-free queries may paginate.
// Names follow frozen write-set order; caller-owned indices identify each operation's target.
// This only checks request shape; it grants no access and does not bind or execute the projection.
func (r Request) PairQueryAppend() ([2]TableName, []int, bool) {
	var zero [2]TableName
	w := r.wire
	writes, reads, ops := w.GetWriteSet(), w.GetReadSet(), w.GetOperations()
	if len(writes) != 2 || len(reads) > 2 || len(ops) < 2 || len(ops) > 64 || len(w.GetResults()) != 0 || compareTables(writes[0], writes[1]) == 0 {
		return zero, nil, false
	}
	writer := func(t *pb.TableIdentifier) int {
		for i, w := range writes {
			if t != nil && compareTables(t, w) == 0 {
				return i
			}
		}
		return -1
	}
	var declared, scanned, targeted [2]bool
	for _, read := range reads {
		i := writer(read)
		if i < 0 || declared[i] {
			return zero, nil, false
		}
		declared[i] = true
	}
	indices := make([]int, len(ops))
	hasQuery := false
	for i, op := range ops {
		if q := op.GetAppend().GetSource().GetQuery(); q != nil {
			hasQuery = true
			dest := writer(op.GetAppend().GetTable())
			if dest < 0 {
				return zero, nil, false
			}
			if q.From != nil {
				src := writer(q.From.GetTable().GetTable())
				if !stableScanPage(q) || src < 0 || !declared[src] {
					return zero, nil, false
				}
				scanned[src] = true
			}
			indices[i], targeted[dest] = dest, true
			continue
		}
		t := op.GetUpdate().GetTable()
		if t == nil {
			t = op.GetDelete().GetTable()
		}
		if edit := op.GetAppend(); edit != nil && boundedInline(edit.GetSource().GetRows()) {
			t = edit.GetTable()
		}
		dest := writer(t)
		if dest < 0 {
			return zero, nil, false
		}
		indices[i], targeted[dest] = dest, true
	}
	if !hasQuery || scanned != declared || !targeted[0] || !targeted[1] {
		return zero, nil, false
	}
	return [2]TableName{NewTableName(writes[0].Namespace, writes[0].Name), NewTableName(writes[1].Namespace, writes[1].Name)}, indices, true
}

// PairUpdates selects 2 through 64 UPDATEs interleaved on exactly two distinct declared writers. Both must be
// targeted, with no explicit reads, results or other operations. It returns names in frozen write-set order
// and one index into that pair per operation. The caller owns the indices; they prove no access or placement.
func (r Request) PairUpdates() ([2]TableName, []int, bool) {
	return r.selectPair(updatesOnly)
}

// PairDeletes selects 2 through 64 DELETEs targeting both distinct declared writers, with no explicit reads or
// results. Names follow frozen write-set order. The caller owns the operation indices; they prove no authority.
func (r Request) PairDeletes() ([2]TableName, []int, bool) {
	return r.selectPair(deletesOnly)
}

// PairMixed selects the same two-writer shape as [Request.PairUpdates], but requires both UPDATE and DELETE
// and accepts no other operation. The caller owns the operation indices. Selection is not authorization.
func (r Request) PairMixed() ([2]TableName, []int, bool) {
	return r.selectPair(updatesAndDeletes)
}

// PairInlineAppend selects 2 through 64 operations on both distinct declared writers, including at least one
// bounded inline APPEND. Other operations may be UPDATEs or DELETEs. No explicit reads or results are allowed.
// The caller owns the operation indices in frozen write-set order. Selection does not validate or authorize rows.
func (r Request) PairInlineAppend() ([2]TableName, []int, bool) {
	return r.selectPair(inlineAppends)
}

// selectPair checks the complete operation sequence and both declared writers before returning any indices.
func (r Request) selectPair(profile sequenceProfile) ([2]TableName, []int, bool) {
	var zero [2]TableName
	w := r.wire
	targets, ops := w.GetWriteSet(), w.GetOperations()
	if len(targets) != 2 || compareTables(targets[0], targets[1]) == 0 || len(ops) < 2 || len(ops) > 64 ||
		len(w.GetResults()) != 0 || len(w.GetReadSet()) != 0 {
		return zero, nil, false
	}
	var used [2]bool
	var updated, deleted, appended bool
	indices := make([]int, len(ops))
	for i, op := range ops {
		t := op.GetUpdate().GetTable()
		if t != nil {
			updated = true
		} else if profile == inlineAppends && op.GetAppend() != nil {
			if !boundedInline(op.GetAppend().GetSource().GetRows()) {
				return zero, nil, false
			}
			t = op.GetAppend().GetTable()
			appended = true
		} else if profile != updatesOnly {
			t = op.GetDelete().GetTable()
			deleted = deleted || t != nil
		}
		switch {
		case t == nil:
			return zero, nil, false
		case compareTables(t, targets[0]) == 0:
			used[0] = true
		case compareTables(t, targets[1]) == 0:
			indices[i], used[1] = 1, true
		default:
			return zero, nil, false
		}
	}
	matches := profile == updatesOnly && updated || profile == deletesOnly && deleted && !updated ||
		profile == updatesAndDeletes && updated && deleted ||
		profile == inlineAppends && appended
	if !used[0] || !used[1] || !matches {
		return zero, nil, false
	}
	return [2]TableName{NewTableName(targets[0].Namespace, targets[0].Name), NewTableName(targets[1].Namespace, targets[1].Name)}, indices, true
}
