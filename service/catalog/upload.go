package catalog

import (
	"fmt"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// uploadRoles maps the roles a writer uploads itself to their stored form. Result and candidate snapshot intents are
// recorded by Prepare.
var uploadRoles = map[ObjectRole]storage.ObjectRole{
	RoleData:                storage.ObjectRole_OBJECT_ROLE_DATA,
	RoleIcebergMetadata:     storage.ObjectRole_OBJECT_ROLE_ICEBERG_METADATA,
	RoleIcebergManifest:     storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST,
	RoleIcebergManifestList: storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST_LIST,
	RoleIndexManifest:       storage.ObjectRole_OBJECT_ROLE_INDEX_MANIFEST,
	RoleIndexRun:            storage.ObjectRole_OBJECT_ROLE_INDEX_RUN,
}

// RecordUpload records the exact typed object a writer's attempt intends to upload, before any of its bytes are sent,
// as the upload intent transactions/<id>/attempts/<n>/uploads/<H(location)>.pb. The object must lie strictly beneath
// one of the attempt's table output prefixes with a managed filename matching its role, and the attempt must
// still be executing under the registration. The
// intent is created as the attempt's growth once the local clock shows the registration certainly unexpired. That
// check holds no gate and does not keep the attempt's names protected: the registration may expire, or a racing
// resolution may fence the attempt and close its registration, meanwhile, after which a sweep may collect the
// attempt's output, and a create held in flight beyond that could recreate a collected name. The create never
// replaces other bytes, and Prepare verifies the registration, its tombstones and the attempt in its section before
// the attempt's objects are used. Recording the identical object again succeeds; another object at the same location
// is a permanent conflict.
func (s *Store) RecordUpload(ctx context.Context, args UploadArgs) error {
	return s.recordUpload(ctx, args, false)
}

// RecordUploadOnce records the same immutable declaration as [Store.RecordUpload], but observes the matching
// live local writer in the registry rather than trusting its caller-supplied local expiry. It does not renew
// anything. It submits at most one create to the dispatcher: exact readback can confirm an unanswered write,
// but an absent readback cannot settle or replay it. The caller must independently maintain the registration
// and reservation and stop on loss. Neither the observation nor this operation grants authority to upload.
func (s *Store) RecordUploadOnce(ctx context.Context, args UploadArgs) error {
	return s.recordUpload(ctx, args, true)
}

// recordUpload checks one typed declaration, using a fresh registry observation and no resend in single mode.
func (s *Store) recordUpload(ctx context.Context, args UploadArgs, single bool) error {
	if err := s.begin(ctx); err != nil {
		return err
	}
	defer s.end()
	reg, obj := args.Registration, args.Object
	role, known := uploadRoles[obj.Role]
	switch {
	case reg.Incarnation != s.args.Incarnation || reg.ID.IsZero():
		return errors.ErrInvalidArgument(ctx, errors.New("registration is not one this process holds"))
	case reg.Transaction == "" || reg.Attempt == 0 || reg.Intent == (model.ObjectRef{}):
		return errors.ErrInvalidArgument(ctx, errors.New("only a transaction attempt's registration records uploads"))
	case !known:
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("object role %d is not one a writer uploads", obj.Role))
	case obj.Ref.Size < 0:
		return errors.ErrInvalidArgument(ctx, errors.New("object size is negative"))
	}
	rel, ok := s.layout.relative(obj.Ref.Location)
	if !ok {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("object %s is not a canonical location in the catalog's scope", obj.Ref.Location))
	}
	if single {
		if err := s.localWriterRef(ctx, reg); err != nil {
			return err
		}
		stop, err := s.uploadStop(ctx, reg)
		if err != nil {
			return err
		}
		reg.ExpiresAt = stop
	}
	if !s.clock.now().Before(reg.ExpiresAt) {
		return ended(ctx, reg)
	}

	tx, n := reg.Transaction, reg.Attempt
	intent := &storage.IntentRecord{}
	if _, err := s.readRefRecord(ctx, "intent", reg.Intent, intentName(tx, n), intent); err != nil {
		return err
	}
	switch {
	case intent.GetTransactionId() != string(tx) || intent.GetAttemptId() != uint64(n) ||
		intent.GetRegistrationId() != reg.ID.String() || intent.GetRegistrationIncarnation() != s.args.Incarnation:
		return corrupt(ctx, "intent of attempt %d of transaction %s does not bind registration %s", n, tx, reg.ID)
	case intent.GetExecutionMode() != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION:
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("transaction %s is a durable read, which uploads no objects", tx))
	}
	control := s.layout.name(attemptDir(tx, n))
	if !s.tableOutput(intent.GetOutputPrefixes(), control, rel, role) {
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("object %s is not a managed %s output of attempt %d of transaction %s",
			obj.Ref.Location, role, n, tx))
	}
	digest, err := digestOf(ctx, intent.GetRequestDigest())
	if err != nil {
		return err
	}
	st, err := s.status(ctx, tx, digest, intent.GetExecutionMode())
	if err != nil {
		return err
	}
	a := st.get(n)
	switch {
	case a == nil:
		return corrupt(ctx, "transaction %s has an intent but no attempt %d", tx, n)
	case a.GetExecution().GetRegistrationId() != reg.ID.String():
		return corrupt(ctx, "attempt %d of transaction %s is not admitted under registration %s", n, tx, reg.ID)
	case single && (!sameStoredRef(a.GetExecution().GetIntent(), reg.Intent) || a.GetExecution().GetBaseEtag() != intent.GetBaseEtag()):
		return corrupt(ctx, "attempt %d of transaction %s does not bind the observed writer's intent and base", n, tx)
	case a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_NEW && a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING:
		return lost(ctx, "attempt %d of transaction %s is no longer executing", n, tx)
	}

	data, err := encode(ctx, &storage.UploadIntentRecord{
		FormatVersion: recordFormat, TransactionId: string(tx), AttemptId: uint64(n),
		Object: &storage.Object{Location: obj.Ref.Location, Sha256: digestText(obj.Ref.Digest), ByteLength: uint64(obj.Ref.Size), Role: role},
	})
	if err != nil {
		return err
	}
	if err := s.refresh(ctx); err != nil {
		return err
	}
	if !s.clock.now().Before(reg.ExpiresAt) {
		return ended(ctx, reg)
	}
	if _, _, err := s.createConditional(ctx, uploadName(tx, n, obj.Ref.Location), data, growth(attemptWork(tx, n)), !single); err != nil {
		if errors.Is(err, errExists) {
			return errors.E(ctx, errors.CatConflict, errors.TypeAlreadyExists, errors.Join(
				fmt.Errorf("attempt %d of transaction %s already intends another object at %s", n, tx, obj.Ref.Location), errors.ErrPermanent))
		}
		return err
	}
	return nil
}

// uploadStop derives a conservative local stop from this exact registration's stored expiry and the timing
// of the registry GET. The caller holds no gate: a concurrent close can end protection before that stop.
func (s *Store) uploadStop(ctx context.Context, reg model.Registration) (time.Time, error) {
	var record storage.LifetimesRecord
	obj, err := s.readRecord(ctx, lifetimesName, &record)
	if err != nil {
		return time.Time{}, err
	}
	g := (registry{record: &record}).find(reg.ID, s.args.Incarnation)
	if g == nil || g.GetState() != storage.RegistrationState_REGISTRATION_STATE_LIVE {
		return time.Time{}, ended(ctx, reg)
	}
	if g.Kind != storage.RegistrationKind_REGISTRATION_KIND_WRITER || !s.names(g, reg) {
		return time.Time{}, errors.ErrInvalidArgument(ctx, errors.New("upload handle does not name this writer registration"))
	}
	p, err := s.timeProof(ctx, obj.timing)
	if err != nil {
		return time.Time{}, err
	}
	stop, err := p.localStop(s.clock.now(), g.ExpiresAt.AsTime())
	if err != nil {
		return time.Time{}, unavailable(ctx, "cannot bound upload registration expiry: %w", err)
	}
	return stop, nil
}
