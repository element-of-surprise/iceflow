package catalog

import (
	"bytes"
	"crypto/sha256"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// identitySlot is a single-use provider cell for an identity create and its initial status create, not a ControlClient.
// Its pool supplies trusted Blob access and a funded cell outside the catalog's counted prefixes. The cell is
// never reset or deleted. Capacity is exclusively assigned to this cell, not a measurement of scope-wide space.
// No process-local state participates in admission or recovery.
type identitySlot struct {
	cells, targets blob.Store
	cell           string
	scope          Scope
	tx             model.TransactionID
	pool           *scopeCells
}

// slotLimit bounds the entire serialized provider record, including its recoverable body.
const slotLimit = sizes.MiB

// slotCharge separates the logical bytes attributed to this cell's observed creates, unresolved creates, and
// unspent completion reservation. It neither measures subsequent status growth nor grants capacity to another cell.
type slotCharge struct {
	retained, pending, reserved int64
}

// charge reads one verified cell version. Its status-observed bit retires the unspent reservation atomically
// with confirming the initial status. Reporting balances rather than refund deltas makes repeated reads idempotent.
func (s identitySlot) charge(ctx context.Context) (slotCharge, error) {
	r, _, err := s.load(ctx)
	if err != nil {
		return slotCharge{}, err
	}
	return cellCharge(r), nil
}

// cellCharge derives the three disjoint balances from a verified cell version.
func cellCharge(r *dispatch.IdentitySlot) slotCharge {
	if r.Create == nil {
		return slotCharge{}
	}
	identity := int64(len(r.Create.Body))
	c := slotCharge{reserved: r.Create.CompletionBytes}
	if r.Observed {
		c.retained = identity
	} else {
		c.pending = identity
	}
	if r.Status != nil {
		status := int64(len(r.Status.Body))
		if r.StatusObserved {
			c.retained += status
			c.reserved = 0
		} else {
			c.pending = status
			c.reserved -= status
		}
	}
	return c
}

// readSlotBlob returns a bounded object only after verifying its bytes, EOF, Close and version, without listing.
func readSlotBlob(ctx context.Context, store blob.Store, loc string) ([]byte, blob.ETag, error) {
	obj, err := store.Get(ctx, loc)
	if err != nil {
		return nil, "", failedGet(ctx, loc, obj, err)
	}
	return readSlotObject(ctx, obj, loc)
}

// readSlotObject verifies and closes an already opened provider or target object. Cancellation observed at
// close discards both bytes and version even if the body and its digest were otherwise correct.
func readSlotObject(ctx context.Context, obj blob.Object, loc string) ([]byte, blob.ETag, error) {
	if err := checkResponseBody(ctx, obj, loc); err != nil {
		return nil, "", err
	}
	data, readErr := readBody(ctx, obj, loc, slotLimit)
	if err := finishSlotObject(ctx, obj, loc, readErr); err != nil {
		return nil, "", err
	}
	return data, obj.ETag, nil
}

// finishSlotObject closes a non-nil body after the read or its refusal and checks its version. Cancellation through close
// precludes an observation; simultaneous read and close errors remain available to the caller.
func finishSlotObject(ctx context.Context, obj blob.Object, loc string, readErr error) error {
	err := errors.Join(readErr, obj.Body.Close())
	if ended := ctx.Err(); ended != nil {
		return errors.Join(contextError(ctx, ended), err)
	}
	if err != nil {
		return err
	}
	if !obj.ETag.Valid() {
		return corrupt(ctx, "missing or invalid strong ETag for %s", loc)
	}
	return nil
}

// matchSlotObject compares an opened target with borrowed, unmodified expected bytes. It closes
// every non-nil body. A match requires a strong version and a live context through close. A different length
// within slotLimit still drains and verifies the entire response without retaining a second record-sized copy.
func matchSlotObject(ctx context.Context, obj blob.Object, loc string, want []byte) (bool, error) {
	if err := checkResponseBody(ctx, obj, loc); err != nil {
		return false, err
	}
	var same bool
	err := bodySize(ctx, obj.Ref, loc, slotLimit)
	if err == nil {
		same, err = compareSizedBody(ctx, obj, loc, want)
	}
	if err := finishSlotObject(ctx, obj, loc, err); err != nil {
		return false, err
	}
	return same, nil
}

// load verifies the provider record, binding it to this account and exact permanent identity destination.
func (s identitySlot) load(ctx context.Context) (*dispatch.IdentitySlot, blob.ETag, error) {
	if err := s.scope.Validate(); err != nil {
		return nil, "", errors.ErrInvalidArgument(ctx, err)
	}
	if len(s.tx) != 64 {
		return nil, "", errors.ErrInvalidArgument(ctx, errors.New("invalid transaction identity"))
	}
	if _, err := digestOf(ctx, string(s.tx)); err != nil {
		return nil, "", err
	}
	data, tag, err := readSlotBlob(ctx, s.cells, s.cell)
	if err != nil {
		return nil, "", err
	}
	var r dispatch.IdentitySlot
	if err := checkProviderWire(ctx, data, r.ProtoReflect().Descriptor()); err != nil {
		return nil, "", err
	}
	if err := proto.Unmarshal(data, &r); err != nil {
		return nil, "", corrupt(ctx, "malformed identity dispatch slot: %v", err)
	}
	dest := newLayout(s.scope).location(identityName(s.tx))
	if r.FormatVersion != 1 || r.Account != s.scope.Account || r.Destination != dest || r.Capacity <= 0 ||
		len(r.ProtoReflect().GetUnknown()) != 0 || (r.Create == nil && r.Observed) {
		return nil, "", corrupt(ctx, "invalid identity dispatch slot or destination")
	}
	if c := r.Create; c != nil {
		d := sha256.Sum256(c.Body)
		if !canonicalUUID(c.OperationId) || len(c.Body) == 0 || !bytes.Equal(d[:], c.Sha256) ||
			c.CompletionBytes <= 0 || int64(len(c.Body)) > r.Capacity-c.CompletionBytes || len(c.ProtoReflect().GetUnknown()) != 0 {
			return nil, "", corrupt(ctx, "invalid identity dispatch enrollment")
		}
	}
	if r.StatusObserved && r.Status == nil {
		return nil, "", corrupt(ctx, "status observation without enrollment")
	}
	// A matching body hash does not bind these bytes to the allocated identity, nor does it prove
	// the completion reservation could ever fund its initial status. Recheck even before recovery reads a target.
	if r.Create != nil && r.Status == nil {
		if err := s.fundStatus(ctx, &r, r.Create.OperationId); err != nil {
			if kindOf(err) == errors.TypeResourceExhausted {
				return nil, "", corrupt(ctx, "enrolled identity cannot fund its initial status")
			}
			return nil, "", err
		}
		r.Status = nil
	}
	if st := r.Status; st != nil {
		if !r.Observed || !canonicalUUID(st.OperationId) || st.OperationId == r.Create.OperationId ||
			len(st.ProtoReflect().GetUnknown()) != 0 || int64(len(st.Body)) > r.Create.CompletionBytes {
			return nil, "", corrupt(ctx, "invalid initial status enrollment")
		}
		want, err := s.statusIntent(ctx, st.OperationId, r.Create.Body)
		if err != nil {
			return nil, "", err
		}
		if !proto.Equal(want, st) {
			return nil, "", corrupt(ctx, "initial status enrollment does not match identity")
		}
	}
	return &r, tag, nil
}

// statusIntent derives the exact revision-zero status from the bound identity, using Identify's own encoder.
func (s identitySlot) statusIntent(ctx context.Context, id string, identity []byte) (*dispatch.InitialStatusCreate, error) {
	var rec storage.IdentityRecord
	if err := decodeRecord(ctx, identity, &rec); err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	scope := rec.GetCatalog()
	if rec.TransactionId != string(s.tx) || scope.GetAccount() != s.scope.Account ||
		scope.GetContainer() != s.scope.Container || scope.GetPrefix() != s.scope.Prefix {
		return nil, corrupt(ctx, "identity does not bind this transaction and scope")
	}
	tx, err := identityDigest(ctx, scope, rec.Principal, rec.IdempotencyKey)
	if err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if tx != s.tx {
		return nil, corrupt(ctx, "identity principal and key do not derive the allocated transaction")
	}
	d, err := digestOf(ctx, rec.RequestDigest)
	if err != nil {
		return nil, err
	}
	body, err := initialStatus(ctx, s.tx, d, rec.ExecutionMode)
	if err != nil {
		return nil, err
	}
	hash := sha256.Sum256(body)
	return &dispatch.InitialStatusCreate{OperationId: id, Body: body, Sha256: hash[:]}, nil
}

// save replaces precisely the loaded cell version. An ambiguous save grants no authority to send.
func (s identitySlot) save(ctx context.Context, r *dispatch.IdentitySlot, tag blob.ETag) error {
	return writeProviderRecord(ctx, s.cells, s.cell, tag, r)
}

// begin atomically reserves the supplied positive completion budget and enrolls one physical create before sending.
// The trusted caller supplies the identity's exact encoded bytes, never a credential, and retains them unmodified
// until return. Even a repeated operation ID cannot send again. No failure releases the reservation.
func (s identitySlot) begin(ctx context.Context, id uuid.UUID, data []byte, completion int64) (blob.WriteResult, error) {
	var zero blob.WriteResult
	if id == uuid.Nil() || len(data) == 0 || completion <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("identity enrollment requires ID, bytes and completion budget"))
	}
	r, tag, err := s.load(ctx)
	if err != nil {
		return zero, err
	}
	if r.Create != nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("identity slot already enrolled"))
	}
	r, err = s.enrollment(ctx, id, data, completion, r.Capacity)
	if err != nil {
		return zero, err
	}
	if err := s.save(ctx, r, tag); err != nil {
		return zero, err
	}
	if err := s.checkSendID(ctx, id, cellSend); err != nil {
		return zero, err
	}
	return s.targets.Put(ctx, blob.PutArgs{Location: r.Destination, IfNoneMatch: true, Body: &bodyReader{data: data},
		Size: int64(len(data)), SHA256: sha256.Sum256(data)})
}

// enrollment builds a complete pending identity record without I/O, checking that its future status fits the slot.
func (s identitySlot) enrollment(ctx context.Context, id uuid.UUID, data []byte, completion, capacity int64) (*dispatch.IdentitySlot, error) {
	if completion <= 0 || capacity <= 0 || len(data) > slotLimit || int64(len(data)) > capacity-completion {
		return nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("identity dispatch capacity exhausted"))
	}
	r := &dispatch.IdentitySlot{FormatVersion: 1, Capacity: capacity, Account: s.scope.Account, Destination: newLayout(s.scope).location(identityName(s.tx))}
	d := sha256.Sum256(data)
	r.Create = &dispatch.IdentityCreate{OperationId: id.String(), Body: data, Sha256: d[:], CompletionBytes: completion}
	// All canonical operation IDs have equal encoded length.
	if err := s.fundStatus(ctx, r, id.String()); err != nil {
		return nil, err
	}
	r.Status = nil
	return r, nil
}

// fundStatus stages the derived status on a private cell copy and checks its byte reservation and final encoded size.
func (s identitySlot) fundStatus(ctx context.Context, r *dispatch.IdentitySlot, id string) error {
	st, err := s.statusIntent(ctx, id, r.Create.Body)
	if err != nil {
		return err
	}
	r.Status = st
	observed := r.Observed
	r.Observed, r.StatusObserved = true, true
	size := proto.Size(r)
	r.Observed, r.StatusObserved = observed, false
	if int64(len(st.Body)) > r.Create.CompletionBytes || size > slotLimit {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("initial status cannot fit reservation or cell"))
	}
	return nil
}

// complete enrolls one physical initial status create against the observed identity's existing reservation. Only
// the acknowledged CAS winner may send it. An enrolled status consumes its exact size even if no reply arrives.
func (s identitySlot) complete(ctx context.Context, id uuid.UUID) (blob.WriteResult, error) {
	return s.completeExact(ctx, id, nil)
}

// completeExact performs complete with an optional expected initial status, checked before enrollment or send.
func (s identitySlot) completeExact(ctx context.Context, id uuid.UUID, expected []byte) (blob.WriteResult, error) {
	var zero blob.WriteResult
	r, tag, err := s.load(ctx)
	if err != nil {
		return zero, err
	}
	if !r.Observed || r.Status != nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("status requires observed identity and unused reservation"))
	}
	if id == uuid.Nil() || id.String() == r.Create.OperationId {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("status create requires a fresh ID"))
	}
	if err := s.fundStatus(ctx, r, id.String()); err != nil {
		return zero, err
	}
	if expected != nil && !bytes.Equal(expected, r.Status.Body) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("status write differs from enrolled identity's initial status"))
	}
	if err := s.save(ctx, r, tag); err != nil {
		return zero, err
	}
	if err := s.checkSendID(ctx, id, cellSend); err != nil {
		return zero, err
	}
	body := r.Status.Body
	return s.targets.Put(ctx, blob.PutArgs{Location: newLayout(s.scope).location(statusName(s.tx)), IfNoneMatch: true,
		Body: &bodyReader{data: body}, Size: int64(len(body)), SHA256: sha256.Sum256(body)})
}

// reconcile records one exact observation of the enrolled identity or its initial status. Neither observation
// identifies the sender. Absence, conflicting bytes (including a later status revision) or a failed CAS never
// authorizes another create. Only a durable status observation retires the unused completion reserve; it remains
// historical, not a current read. If the CAS response is lost, charge reads the actual durable outcome.
func (s identitySlot) reconcile(ctx context.Context) error {
	_, err := s.observeEnrolled(ctx, false)
	return err
}

// observeEnrolled reconciles one verified enrollment. Only cold or refresh recovery of a canonical pool may
// distinguish a missing immutable identity on the target GET itself. This never marks that identity observed.
// A successful GET is compared with at most 32 KiB of payload scratch, including when its length differs;
// cancellation by body close prevents the observed-bit CAS.
func (s identitySlot) observeEnrolled(ctx context.Context, allowAbsent bool) (bool, error) {
	r, tag, err := s.load(ctx)
	if err != nil {
		return false, err
	}
	if r.Create == nil || r.StatusObserved || (r.Observed && r.Status == nil) {
		return false, nil
	}
	loc, want := r.Destination, r.Create.Body
	if r.Observed {
		loc, want = newLayout(s.scope).location(statusName(s.tx)), r.Status.Body
	}
	obj, err := s.targets.Get(ctx, loc)
	if err != nil {
		err = failedGet(ctx, loc, obj, err)
		// Never discard a cleanup or transport error joined alongside a nominal 404.
		if allowAbsent && !r.Observed && blob.MissingObject(err) {
			return true, ctx.Err()
		}
		return false, err
	}
	same, err := matchSlotObject(ctx, obj, loc, want)
	if err != nil {
		return false, err
	}
	if !same {
		if r.Observed {
			return false, unavailable(ctx, "cannot confirm initial status from a different version")
		}
		return false, corrupt(ctx, "permanent identity differs from enrolled bytes")
	}
	if r.Observed {
		r.StatusObserved = true
	} else {
		r.Observed = true
	}
	return false, s.save(ctx, r, tag)
}
