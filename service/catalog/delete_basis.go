package catalog

import (
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// DeleteBasis contains the historical inputs a replay expects its single-table DELETE to have registered.
type DeleteBasis struct {
	// Base names the snapshot by UUID, sequence, location and record digest. No pointer ETag is implied.
	Base *storage.SnapshotRef
	// Target names the sole effective reader and writer by qualified name and stable UUID.
	Target *storage.TableID
	// Graph covers the whole constraint graph.
	Graph model.Digest
	// Definition is the target's semantic constraint-set digest in the storage format.
	Definition string
}

// CheckDeleteBasis checks the frozen command, durable identity and registered execution as in [Store.CheckWriterCommand],
// and compares the stored base, graph, effective sets and definition binding to the supplied replay observations.
// Even an empty DELETE needs exactly one target in each set and one definition. Inputs are borrowed until return.
// Success returns the checked request digest; failure returns zero. This does not read the base, authenticate
// the observations independently, check current authorization or certify that any native validation ran.
func (s *Store) CheckDeleteBasis(ctx context.Context, a WriterCommand, b DeleteBasis) (model.Digest, error) {
	var zero model.Digest
	if err := s.begin(ctx); err != nil {
		return zero, err
	}
	defer s.end()
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	cmd := a.Command.Command()
	req := cmd.Request()
	name, ok := req.InitialDeleteTarget(0)
	table := b.Target.GetTable()
	if !req.IsSingleDelete() || !ok || b.Base == nil || name.Namespace() != table.GetNamespace() || name.Name() != table.GetName() {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("validation basis requires the frozen DELETE target and a base"))
	}
	intent, err := s.writerCommandIntent(ctx, a)
	if err != nil {
		return zero, err
	}
	reads, writes, defs := intent.EffectiveReads, intent.EffectiveWrites, intent.DefinitionDigests
	if !proto.Equal(intent.Base, b.Base) || intent.ConstraintGraphSha256 != digestText(b.Graph) ||
		len(reads) != 1 || !proto.Equal(reads[0], b.Target) || len(writes) != 1 || !proto.Equal(writes[0], b.Target) ||
		len(defs) != 1 || defs[0].TableUuid != b.Target.GetTableUuid() || defs[0].Sha256 != b.Definition {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("replayed DELETE basis differs from its recorded intent"))
	}
	return a.Identity.Digest, nil
}
