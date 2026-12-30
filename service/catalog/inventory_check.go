package catalog

import (
	"crypto/sha256"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// CheckUploadInventory checks proposed objects.pb bytes against the specified local writer registration's
// durable status, attempt intent and individual upload intents, without reading payloads or writing the inventory.
// The caller must not modify raw until return. On success it returns the exact prospective control reference;
// failure returns the zero reference. It checks recorded identities and descriptors, not registration liveness,
// current grants or ownership, omitted files, native contents, or transaction outcome. A closed or expired
// registration of this incarnation can identify historical evidence while the required records remain available;
// a successful check grants no permission to write. A missing individual upload intent is retryable
// TemporaryUnavailable: observing again may succeed, but absence is not permission to resend.
func (s *Store) CheckUploadInventory(ctx context.Context, reg model.Registration, raw []byte) (model.ObjectRef, error) {
	var zero model.ObjectRef
	if err := s.begin(ctx); err != nil {
		return zero, err
	}
	defer s.end()
	return s.checkUploadInventory(ctx, reg, raw)
}

// checkUploadInventory checks proposed bytes while the caller owns a Store operation.
func (s *Store) checkUploadInventory(ctx context.Context, reg model.Registration, raw []byte) (model.ObjectRef, error) {
	var zero model.ObjectRef
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	if err := s.localWriterRef(ctx, reg); err != nil {
		return zero, err
	}
	tx, n := reg.Transaction, reg.Attempt
	var inventory storage.InventoryRecord
	if err := decodeRecord(ctx, raw, &inventory); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if inventory.TransactionId != string(tx) || inventory.AttemptId != uint64(n) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("inventory differs from registration attempt"))
	}
	intent, err := s.recordedWriterIntent(ctx, reg)
	if err != nil {
		return zero, err
	}
	if err := s.checkInventoryObjects(ctx, intent, &inventory); err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return zero, unavailable(ctx, "an expected upload intent is not yet observable for attempt %d of transaction %s", n, tx)
		}
		return zero, err
	}
	digest := sha256.Sum256(raw)
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	return model.ObjectRef{Location: s.layout.location(inventoryName(tx, n)), Digest: digest, Size: int64(len(raw))}, nil
}

// localWriterRef requires an exact local writer intent name before consulting stored evidence.
func (s *Store) localWriterRef(ctx context.Context, reg model.Registration) error {
	tx, n := reg.Transaction, reg.Attempt
	if reg.Incarnation != s.args.Incarnation || reg.ID.IsZero() || !hexText.MatchString(string(tx)) || n == 0 ||
		reg.Intent.Location != s.layout.location(intentName(tx, n)) {
		return errors.ErrInvalidArgument(ctx, errors.New("writer evidence requires a local attempt registration and its exact intent"))
	}
	return nil
}

// recordedWriterIntent checks caller-supplied registration identity against the stored execution before using the
// intent reference, distinguishing a caller mismatch from a contradiction between two stored records.
func (s *Store) recordedWriterIntent(ctx context.Context, reg model.Registration) (*storage.IntentRecord, error) {
	tx, n := reg.Transaction, reg.Attempt
	var st storage.StatusRecord
	if _, err := s.readRecord(ctx, statusName(tx), &st); err != nil {
		return nil, err
	}
	if st.TransactionId != string(tx) {
		return nil, corrupt(ctx, "writer status does not identify transaction %s", tx)
	}
	exec := (status{record: &st}).get(n).GetExecution()
	if st.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || !sameStoredRef(exec.GetIntent(), reg.Intent) ||
		exec.GetRegistrationId() != reg.ID.String() {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("writer registration does not match the stored publication attempt"))
	}
	intent := &storage.IntentRecord{}
	if _, err := s.readRefRecord(ctx, "intent", reg.Intent, intentName(tx, n), intent); err != nil {
		return nil, err
	}
	if intent.TransactionId != st.TransactionId || intent.AttemptId != uint64(n) || intent.RequestDigest != st.RequestDigest ||
		intent.ExecutionMode != st.ExecutionMode || intent.RegistrationId != exec.RegistrationId || intent.BaseEtag != exec.BaseEtag {
		return nil, corrupt(ctx, "writer intent disagrees with stored execution of attempt %d of transaction %s", n, tx)
	}
	if intent.RegistrationIncarnation != reg.Incarnation {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("writer registration belongs to another incarnation"))
	}
	return intent, nil
}
