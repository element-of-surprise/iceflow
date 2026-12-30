package catalog

import (
	"crypto/sha256"
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// WriterEvidence names both control records observed for a writer. It conveys no publication authority.
type WriterEvidence struct {
	// Inventory is the exact objects.pb observed first.
	Inventory model.ObjectRef
	// Validation is the exact validation.pb observed second.
	Validation model.ObjectRef
}

// MatchWriterEvidence compares the local writer's two stored control bodies with caller-supplied bytes.
// The caller must not modify the bytes until return. Both must be nonempty and fit the catalog record ceiling.
// It verifies the recorded execution and derives both names itself; it does not decode or certify the supplied
// evidence. An absent object is a failed observation, not permission to resend. Other bytes at an immutable name
// are a conflict. Any failure returns neither reference. The sequential reads do not prove simultaneous presence,
// current lifetime, authentication or an outcome; this operation never writes, settles, retries or renews.
func (s *Store) MatchWriterEvidence(ctx context.Context, reg model.Registration, inventory, validation []byte) (WriterEvidence, error) {
	if err := s.begin(ctx); err != nil {
		return WriterEvidence{}, err
	}
	defer s.end()
	if err := ctx.Err(); err != nil {
		return WriterEvidence{}, contextError(ctx, err)
	}
	if err := s.localWriterRef(ctx, reg); err != nil {
		return WriterEvidence{}, err
	}
	if len(inventory) == 0 || len(validation) == 0 || len(inventory) > maxRecordBytes || len(validation) > maxRecordBytes {
		return WriterEvidence{}, errors.ErrInvalidArgument(ctx, errors.New("expected writer evidence must fit two nonempty control records"))
	}
	if _, err := s.recordedWriterIntent(ctx, reg); err != nil {
		return WriterEvidence{}, err
	}
	match := func(rel string, data []byte) (model.ObjectRef, error) {
		_, same, err := s.readback(ctx, rel, data)
		if err != nil {
			return model.ObjectRef{}, err
		}
		if err := ctx.Err(); err != nil {
			return model.ObjectRef{}, contextError(ctx, err)
		}
		if !same {
			return model.ObjectRef{}, errors.E(ctx, errors.CatConflict, errors.TypeAlreadyExists,
				errors.Join(fmt.Errorf("immutable writer evidence at %s differs from expected bytes", rel), errors.ErrPermanent))
		}
		return model.ObjectRef{Location: s.layout.location(rel), Digest: sha256.Sum256(data), Size: int64(len(data))}, nil
	}
	i, err := match(inventoryName(reg.Transaction, reg.Attempt), inventory)
	if err != nil {
		return WriterEvidence{}, err
	}
	v, err := match(validationName(reg.Transaction, reg.Attempt), validation)
	if err != nil {
		return WriterEvidence{}, err
	}
	return WriterEvidence{Inventory: i, Validation: v}, nil
}
