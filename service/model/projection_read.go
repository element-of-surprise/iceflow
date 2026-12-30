package model

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"google.golang.org/protobuf/proto"
)

// ProjectionRead selects one read-only operation and its post-operation query without copying either frozen plan.
// The two names are in source order: zero populated names means source-free, one means both queries scan that
// declared table, and two means both have the same direct join. A self-join repeats the one declared name.
// Failure returns only zero values.
// This checks neither permissions nor the evaluator's expression support.
func (r Request) ProjectionRead() (Query, Query, [2]TableName, bool) {
	w := r.wire
	var names [2]TableName
	if w == nil || len(w.WriteSet) != 0 || len(w.Operations) != 1 || len(w.Results) != 1 || w.Results[0].GetOperation() != 0 {
		return Query{}, Query{}, names, false
	}
	op, result := w.Operations[0].GetQuery(), w.Results[0].GetQuery()
	if op == nil || result == nil {
		return Query{}, Query{}, names, false
	}
	switch {
	case len(w.ReadSet) == 0 && op.From == nil && result.From == nil:
	case len(w.ReadSet) == 1 && proto.Equal(op.From.GetTable().GetTable(), w.ReadSet[0]) &&
		proto.Equal(result.From.GetTable().GetTable(), w.ReadSet[0]):
		names[0] = NewTableName(w.ReadSet[0].Namespace, w.ReadSet[0].Name)
	default:
		var ok bool
		if names, ok = JoinedReadSources(w); !ok {
			return Query{}, Query{}, names, false
		}
	}
	return Query{wire: op}, Query{wire: result}, names, true
}

// JoinedReadSources returns the declared names in join order for a read-only operation and result with identical
// direct joins. A self-join requires one declared table and two distinct explicit aliases. The caller supplies
// structurally validated input; nothing is copied, retained or authorized.
func JoinedReadSources(w *pb.ExecuteTransactionRequest) ([2]TableName, bool) {
	var names [2]TableName
	if w == nil || len(w.WriteSet) != 0 || len(w.Operations) != 1 || len(w.Results) != 1 ||
		w.Results[0].GetOperation() != 0 {
		return names, false
	}
	from := w.Operations[0].GetQuery().GetFrom()
	j := from.GetJoin()
	switch j.GetKind() {
	case pb.JoinKind_JOIN_KIND_INNER, pb.JoinKind_JOIN_KIND_LEFT, pb.JoinKind_JOIN_KIND_RIGHT, pb.JoinKind_JOIN_KIND_FULL:
	case pb.JoinKind_JOIN_KIND_CROSS:
		if j.Predicate != nil {
			return names, false
		}
	default:
		return names, false
	}
	if !proto.Equal(from, w.Results[0].GetQuery().GetFrom()) {
		return names, false
	}
	x, y := j.GetLeft().GetTable().GetTable(), j.GetRight().GetTable().GetTable()
	if x == nil || y == nil || x.Name == "" || y.Name == "" || x.Namespace == "" || y.Namespace == "" {
		return names, false
	}
	if x.Namespace == y.Namespace && x.Name == y.Name {
		l, r := j.Left.GetTable().Alias, j.Right.GetTable().Alias
		if len(w.ReadSet) != 1 || !proto.Equal(x, w.ReadSet[0]) || !proto.Equal(y, w.ReadSet[0]) || l == "" || r == "" || l == r {
			return names, false
		}
	} else if len(w.ReadSet) != 2 || !(proto.Equal(x, w.ReadSet[0]) && proto.Equal(y, w.ReadSet[1]) ||
		proto.Equal(x, w.ReadSet[1]) && proto.Equal(y, w.ReadSet[0])) {
		return names, false
	}
	return [2]TableName{NewTableName(x.Namespace, x.Name), NewTableName(y.Namespace, y.Name)}, true
}
