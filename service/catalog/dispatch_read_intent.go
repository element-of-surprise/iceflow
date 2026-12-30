package catalog

import (
	"bytes"
	"crypto/sha256"
	"slices"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// matchesIntentIdentity compares the immutable identity's content digest, execution mode, request and admitted
// deadline with the intent. The caller separately checks the canonical identity location and attempt.
func matchesIntentIdentity(v *storage.IntentRecord, id *storage.IdentityRecord, digest []byte) bool {
	return v.ExecutionMode == id.ExecutionMode && v.RequestDigest == id.RequestDigest &&
		v.GetIdentity().GetSha256() == digestText(model.Digest(digest)) && !after(v.AbsoluteDeadline, id.AdmittedDeadline)
}

// checkManifestIdentities binds each attempt manifest in a loaded recovery root to its separately stored
// initialized cell before any pending observation can be settled. The root loader already bound the ticket
// and manifest, if present; a ticketless read also needs a read identity. No target is read or written.
func (p scopeCells) checkManifestIdentities(ctx context.Context, root *dispatch.ScopeCells) error {
	for _, m := range root.CursorRoots {
		if m.Transaction == "" {
			continue
		}
		tx := model.TransactionID(m.Transaction)
		i, ok := allocationIndex(root, tx)
		if !ok {
			return corrupt(ctx, "attempt manifest has no allocation")
		}
		if _, err := p.manifestCell(ctx, root.Allocations[i], m, ""); err != nil {
			return err
		}
	}
	return ctx.Err()
}

// manifestCell binds a validated attempt manifest to the initialized cell of its matching allocation. After the
// cell, identity and manifest checks, a nonempty op retained by the cell returns permanent IdempotencyMismatch.
// The strong version identifies only this read; it does not bracket the root or establish global ID freshness.
func (p scopeCells) manifestCell(ctx context.Context, a *dispatch.CellAllocation, m *dispatch.CursorRoots, op string) (blob.ETag, error) {
	slot, tag, err := p.slot(model.TransactionID(a.Transaction)).load(ctx)
	if err != nil {
		return "", err
	}
	if err := checkAllocation(ctx, a, slot); err != nil {
		return "", err
	}
	var id storage.IdentityRecord
	if err := decodeRecord(ctx, slot.Create.Body, &id); err != nil {
		return "", codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if m.TicketId == "" && id.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY ||
		m.TicketId != "" && (id.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_PUBLICATION || id.RequestKind != model.KindDrainMember) {
		return "", corrupt(ctx, "attempt manifest does not match enrolled identity kind or mode")
	}
	if m.Intent != nil {
		var v storage.IntentRecord
		if err := decodeRecord(ctx, m.Intent.Body, &v); err != nil {
			return "", codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
		}
		if !matchesIntentIdentity(&v, &id, slot.Create.Sha256) {
			return "", corrupt(ctx, "attempt intent does not match enrolled identity")
		}
	}
	if op != "" && cellUsesID(slot, op) {
		return "", duplicateSendID(ctx)
	}
	return tag, nil
}

// checkReadIntent binds the permanent create to the exact first attempt, its sole selected head and its observed
// manifest, and returns the decoded intent. It does not bind a writer intent to its original reservation, which
// needs the allocation root, authenticate the caller, validate a plan or authorize I/O.
func (p scopeCells) checkReadIntent(ctx context.Context, r *dispatch.CursorRoots, roots *storage.RootsRecord) (*storage.IntentRecord, error) {
	n := r.Intent
	h := sha256.Sum256(n.Body)
	if !r.Observed || r.Transaction == "" || !canonicalUUID(n.OperationId) || n.OperationId == r.OperationId || !bytes.Equal(n.Sha256, h[:]) {
		return nil, corrupt(ctx, "invalid first read intent enrollment")
	}
	var intent storage.IntentRecord
	if err := decodeRecord(ctx, n.Body, &intent); err != nil {
		return nil, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	d := digestText(model.Digest(r.Sha256))
	l := newLayout(p.scope)
	mode := storage.ExecutionMode_EXECUTION_MODE_READ_ONLY
	if r.TicketId != "" {
		mode = storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
		if len(intent.EffectiveReads)+len(intent.EffectiveWrites)+len(intent.DefinitionDigests) != 0 {
			return nil, unsupported(ctx, "control writer intent cannot access tables")
		}
	}
	if intent.TransactionId != r.Transaction || intent.AttemptId != 1 || intent.ExecutionMode != mode || intent.GetReservationTicketId() != r.TicketId ||
		intent.GetIdentity().GetLocation() != l.location(identityName(model.TransactionID(r.Transaction))) || intent.GetRootManifest().GetSha256() != d ||
		intent.RootManifest.Location != l.location(rootsName(d)) || !slices.Equal(intent.OutputPrefixes, roots.OutputPrefixes) ||
		len(roots.Snapshots) != 1 || !proto.Equal(intent.Base, roots.Snapshots[0]) {
		return nil, corrupt(ctx, "first read intent differs from its bound manifest or identity location")
	}
	return &intent, nil
}

// createReadIntent enrolls a head-based read's immutable intent only after fresh checks of the identity,
// admitting status, manifest and base pointer, and, for a control writer, that the attempt's original observed
// reservation could have issued it. Known duplicate IDs are refused before consuming the immutable grant.
// The acknowledged winner checks again before its one send; no write permit results.
func (c *dispatchClient) createReadIntent(ctx context.Context, w ControlWrite) (blob.WriteResult, error) {
	var zero blob.WriteResult
	p, tx := c.pool, w.Work.Transaction
	if w.ID == uuid.Nil() || w.Work.Attempt != 1 || w.Use != ControlNewGrowth || w.Begin != nil || !w.Put.IfNoneMatch || w.Put.IfMatch != "" ||
		w.Put.LeaseID != (blob.LeaseID{}) || w.Put.Location != newLayout(p.scope).location(intentName(tx, 1)) {
		return zero, unsupported(ctx, "only create-only first read intents are supported")
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	var v storage.IntentRecord
	if err := decodeRecord(ctx, body, &v); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if v.TransactionId != string(tx) || v.RegistrationIncarnation != c.incarnation || v.AttemptId != 1 {
		return zero, unsupported(ctx, "not this holder's first read intent")
	}
	digest, err := digestOf(ctx, v.GetRootManifest().GetSha256())
	if err != nil {
		return zero, err
	}
	if err := p.observeCursorRoots(ctx, digest[:]); err != nil {
		return zero, err
	}
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := rootsIndex(root, digest[:])
	if !ok || root.CursorRoots[i].Transaction != string(tx) {
		return zero, unsupported(ctx, "no manifest enrolled for this read attempt")
	}
	r := root.CursorRoots[i]
	if r.Intent != nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("read intent already enrolled"))
	}
	ticket, err := c.workTicket(ctx, root, tx)
	if err != nil {
		return zero, err
	}
	if ticket != r.TicketId || ticket != v.GetReservationTicketId() {
		return zero, unsupported(ctx, "attempt intent differs from its held ticket")
	}
	slot, _, err := p.slot(tx).load(ctx)
	if err != nil {
		return zero, err
	}
	var identity storage.IdentityRecord
	if err := decodeRecord(ctx, slot.Create.Body, &identity); err != nil {
		return zero, err
	}
	if !matchesIntentIdentity(&v, &identity, slot.Create.Sha256) {
		return zero, unsupported(ctx, "first read intent differs from its admitted identity")
	}
	// A loaded root already bound r to its allocation; a writer intent must also be one its original reservation,
	// not a later renewal or the admitted identity, could have issued.
	_, res, err := manifestAllocation(ctx, root, r)
	if err != nil {
		return zero, err
	}
	if res != nil && !issuedBy(res, &v) {
		return zero, unsupported(ctx, "first read intent was not issued by its original reservation")
	}
	data, actual, err := readSlotBlob(ctx, p.targets, newLayout(p.scope).location(currentName))
	if err != nil {
		return zero, err
	}
	var pointer storage.CurrentRecord
	if err := decodeRecord(ctx, data, &pointer); err != nil {
		return zero, codecError(ctx, errors.CatStorage, errors.TypeCorruptMetadata, err)
	}
	if string(actual) != v.BaseEtag || digestText(sha256.Sum256(data)) != v.BasePointerSha256 || !proto.Equal(pointerRef(&pointer), v.Base) {
		return zero, unavailable(ctx, "read intent base pointer differs from current")
	}
	for _, other := range root.CursorRoots {
		if other.GetIntent().GetOperationId() == w.ID.String() || other.OperationId == w.ID.String() {
			return zero, duplicateSendID(ctx)
		}
	}
	n := int64(len(body))
	if room.operations == 0 || n > room.bytes || n > room.free {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("read intent exceeds available envelopes"))
	}
	if err := p.checkGrowth(ctx, tag, n); err != nil {
		return zero, err
	}
	if err := p.slot(tx).scanSendID(ctx, root, w.ID, unusedSend); err != nil {
		return zero, err
	}
	r.Intent = &dispatch.ReadCreate{OperationId: w.ID.String(), Sha256: w.Put.SHA256[:], Body: body}
	if _, err := p.checkCursorRoots(ctx, r); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(tx).checkSendID(ctx, w.ID, readIntentSend); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfNoneMatch: true, Size: n, SHA256: w.Put.SHA256, Body: &bodyReader{data: body}})
}
