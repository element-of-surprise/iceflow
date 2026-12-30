package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// BindMergeKey returns the ordered fields of the exact eligible MERGE target key. See [constraintbind.BindMergeKey]
// for the required table provenance and supported key types. It checks no source keys and authorizes no mutation.
func BindMergeKey(ctx context.Context, m *pb.Merge, t model.ImTable) (immutable.Slice[int32], error) {
	return constraintbind.BindMergeKey(ctx, m, t)
}

// ForeignKeyPair identifies one ordered component in a bound flat foreign key.
type ForeignKeyPair = constraintbind.ForeignKeyPair

// BindForeignKey resolves the stored key on trusted, hydrated child and parent tables from the same overlay.
// For a self-reference child supplies both definitions. The returned mapping establishes neither matching
// rows nor authorization. See [constraintbind.BindForeignKey] for supported types and refusal semantics.
func BindForeignKey(ctx context.Context, key model.ConstraintKey, child, parent model.ImTable) (immutable.Slice[ForeignKeyPair], error) {
	binding, err := constraintbind.BindForeignKey(ctx, key, child, parent)
	return binding.Pairs, err
}
