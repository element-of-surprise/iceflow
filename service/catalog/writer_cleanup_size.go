package catalog

import (
	"math"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// writerCleanupSize counts full registry replacement bodies for two alternative local cleanup sequences:
// remove the writer then clear its ticket, or remove both together. The alternatives are not three sends.
type writerCleanupSize struct {
	remove, clear, combined int64
}

// writerCleanup measures replacements from the pre-insertion registry, preserving every unrelated row.
// The caller must have validated a single insertion preserving the ticket and enough revisions for individual
// releases. It refuses already closed rows, which the Store would prune, and assumes no intervening renewal,
// edit or release. It does not reconstruct bytes for recovery
// and says nothing about a particular target's current version, lease, or the cost of terminating the status.
func writerCleanup(ctx context.Context, prior []byte) (writerCleanupSize, error) {
	var r storage.LifetimesRecord
	if err := decodeRecord(ctx, prior, &r); err != nil {
		return writerCleanupSize{}, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if r.Reservation == nil || r.Revision > math.MaxUint64-3 {
		return writerCleanupSize{}, unsupported(ctx, "cannot size writer release and ticket clearance")
	}
	for _, row := range r.Registrations {
		if row.State == storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			return writerCleanupSize{}, unsupported(ctx, "cannot size stationary cleanup with a closed registration")
		}
	}
	// Both alternatives share the same first post-insertion revision. The writer is absent in both.
	r.Revision += 2
	n := writerCleanupSize{remove: int64(proto.Size(&r))}
	r.Reservation = nil
	n.combined = int64(proto.Size(&r))
	r.Revision++
	n.clear = int64(proto.Size(&r))
	return n, nil
}
