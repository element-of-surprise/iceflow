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
	"google.golang.org/protobuf/proto"
)

// readPart distinguishes the canonical immutable destinations belonging to a first read.
type readPart uint8

const (
	readManifest readPart = iota
	readIntent
	readUpload
	readResult
)

// readCreates returns the attempt-directory creates in dependency order, including any absent ones.
func readCreates(r *dispatch.CursorRoots) [3]*dispatch.ReadCreate {
	return [3]*dispatch.ReadCreate{r.Intent, r.Upload, r.Result}
}

// create returns the selected attempt-directory receipt; the manifest has a separate content-addressed record.
func (part readPart) create(r *dispatch.CursorRoots) *dispatch.ReadCreate {
	switch part {
	case readIntent:
		return r.Intent
	case readUpload:
		return r.Upload
	case readResult:
		return r.Result
	}
	return nil
}

// readName returns the sole layout-relative destination for an attempt-directory part.
func (p scopeCells) readName(tx model.TransactionID, part readPart) string {
	switch part {
	case readIntent:
		return intentName(tx, 1)
	case readUpload:
		return uploadName(tx, 1, newLayout(p.scope).location(resultName(tx, 1)))
	case readResult:
		return resultName(tx, 1)
	}
	panic("readName requires an attempt-directory part")
}

// checkReadOutputs verifies the upload declaration and exact result as a chain rooted in the first
// read's observed intent. Neither existence nor a valid payload means its status has completed.
func (p scopeCells) checkReadOutputs(ctx context.Context, r *dispatch.CursorRoots) error {
	if r.Upload == nil && r.Result == nil {
		return nil
	}
	if !r.Intent.GetObserved() || r.Upload == nil || r.Transaction == "" {
		return corrupt(ctx, "result upload requires a confirmed read intent")
	}
	for _, n := range [...]*dispatch.ReadCreate{r.Upload, r.Result} {
		if n != nil {
			h := sha256.Sum256(n.Body)
			if !canonicalUUID(n.OperationId) || !bytes.Equal(h[:], n.Sha256) {
				return corrupt(ctx, "invalid read output receipt")
			}
		}
	}
	var u storage.UploadIntentRecord
	if err := decodeRecord(ctx, r.Upload.Body, &u); err != nil {
		return err
	}
	tx := model.TransactionID(r.Transaction)
	o := u.Object
	if u.TransactionId != r.Transaction || u.AttemptId != 1 || o.GetLocation() != newLayout(p.scope).location(resultName(tx, 1)) ||
		o.Role != storage.ObjectRole_OBJECT_ROLE_RESULT || o.ByteLength == 0 || o.ByteLength > slotLimit {
		return corrupt(ctx, "upload is not a bounded result of its read attempt")
	}
	if n := r.Result; n != nil {
		if !r.Upload.Observed || o.Sha256 != digestText(model.Digest(n.Sha256)) || o.ByteLength != uint64(len(n.Body)) {
			return corrupt(ctx, "read payload differs from confirmed upload")
		}
		var v storage.ResultPayload
		var intent storage.IntentRecord
		if err := decodeRecord(ctx, n.Body, &v); err != nil {
			return err
		}
		if err := decodeRecord(ctx, r.Intent.Body, &intent); err != nil {
			return err
		}
		if v.TransactionId != r.Transaction || v.AttemptId != 1 || v.RequestDigest != intent.RequestDigest {
			return corrupt(ctx, "read payload belongs to another command or attempt")
		}
	}
	return nil
}

// readOutputManifest resolves the registration's exact manifest and requires a result receipt.
func readOutputManifest(ctx context.Context, root *dispatch.ScopeCells, g *storage.Registration) (*dispatch.CursorRoots, error) {
	d, err := digestOf(ctx, g.RootManifest.Sha256)
	if err != nil {
		return nil, err
	}
	j, ok := rootsIndex(root, d[:])
	if !ok || root.CursorRoots[j].Result == nil {
		return nil, unavailable(ctx, "reader has no enrolled result")
	}
	return root.CursorRoots[j], nil
}

// checkCompletedOutput binds a read completion to the enrolled result and reader. The catalog, not
// this shape check, measures time and chooses an expiry under the configured retention policy.
func checkCompletedOutput(ctx context.Context, g *storage.Registration, m *dispatch.CursorRoots, a *storage.AttemptStatus) error {
	c := a.ReadCompletion
	var u storage.UploadIntentRecord
	if err := decodeRecord(ctx, m.Upload.Body, &u); err != nil {
		return err
	}
	ref := a.GetResult().GetResult()
	if c == nil || c.RegistrationId != g.Id || c.Incarnation != g.Incarnation || !proto.Equal(c.RootSnapshot, g.RootSnapshot) ||
		!proto.Equal(c.CompletedAt, a.UpdatedAt) || ref.GetLocation() != u.Object.Location || ref.GetSha256() != u.Object.Sha256 {
		return unsupported(ctx, "completion does not name the enrolled result, reader and base")
	}
	return nil
}

// createReadOutput enrolls one immutable output of an admitted durable read. Upload declarations and
// payloads spend separate growth and pending grants; a declaration promises neither capacity nor completion.
// It refuses known ID reuse before enrollment and checks again after the enrollment CAS before sending.
// A duplicate that appears in another cell between scans can leave an enrolled but unsent output.
func (c *dispatchClient) createReadOutput(ctx context.Context, w ControlWrite, part readPart) (blob.WriteResult, error) {
	var zero blob.WriteResult
	p, tx := c.pool, w.Work.Transaction
	if w.ID == uuid.Nil() || w.Work.Attempt != 1 || w.Use != ControlNewGrowth || w.Begin != nil || !w.Put.IfNoneMatch || w.Put.IfMatch != "" ||
		w.Put.LeaseID != (blob.LeaseID{}) || w.Put.Location != newLayout(p.scope).location(p.readName(tx, part)) {
		return zero, unsupported(ctx, "only create-only first read outputs are supported")
	}
	body, err := controlBytes(ctx, w.Put)
	if err != nil {
		return zero, err
	}
	if part == readResult {
		if err := p.observeReadUpload(ctx, tx); err != nil {
			return zero, err
		}
	}
	root, tag, room, err := p.loadRoom(ctx)
	if err != nil {
		return zero, err
	}
	i, ok := allocationIndex(root, tx)
	if !ok {
		return zero, unavailable(ctx, "no allocated read")
	}
	f := root.Allocations[i].FirstAttempt
	if !f.GetReadAdmission().GetObserved() || f.Terminal != nil {
		return zero, unavailable(ctx, "read output requires an observed admitted read")
	}
	var st storage.StatusRecord
	if err := decodeRecord(ctx, f.ReadAdmission.Body, &st); err != nil {
		return zero, err
	}
	reader, err := readExecution(ctx, root, tx, &st)
	if err != nil {
		return zero, err
	}
	if reader.Incarnation != c.incarnation || reader.Release != nil {
		return zero, unavailable(ctx, "read output requires its registered holder")
	}
	g, err := cursorRegistration(ctx, reader)
	if err != nil {
		return zero, err
	}
	d, err := digestOf(ctx, g.RootManifest.Sha256)
	if err != nil {
		return zero, err
	}
	j, ok := rootsIndex(root, d[:])
	if !ok {
		return zero, corrupt(ctx, "missing registered roots")
	}
	r := root.CursorRoots[j]
	if part.create(r) != nil {
		return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("read output already enrolled"))
	}
	size := int64(len(body))
	if room.operations == 0 || size > room.bytes || size > room.free {
		return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("read output exceeds pool envelopes"))
	}
	if err := p.checkGrowth(ctx, tag, size); err != nil {
		return zero, err
	}
	if err := p.slot(tx).scanSendID(ctx, root, w.ID, unusedSend); err != nil {
		return zero, err
	}
	n := &dispatch.ReadCreate{OperationId: w.ID.String(), Sha256: w.Put.SHA256[:], Body: body}
	stage := readUploadSend
	if part == readUpload {
		r.Upload = n
	} else {
		r.Result, stage = n, readResultSend
	}
	if err := p.checkReadOutputs(ctx, r); err != nil {
		return zero, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	if err := p.saveRoot(ctx, tag, root); err != nil {
		return zero, err
	}
	if err := p.slot(tx).checkSendID(ctx, w.ID, stage); err != nil {
		return zero, err
	}
	return p.targets.Put(ctx, blob.PutArgs{Location: w.Put.Location, IfNoneMatch: true, Body: &bodyReader{data: body}, Size: size, SHA256: w.Put.SHA256})
}

// observeReadUpload confirms the first read's own declaration before any independent grant for its
// result. The caller loads a fresh root for admission after this possible observation CAS.
func (p scopeCells) observeReadUpload(ctx context.Context, tx model.TransactionID) error {
	root, _, _, err := p.load(ctx)
	if err != nil {
		return err
	}
	for _, r := range root.CursorRoots {
		if r.Transaction == string(tx) {
			return p.observeReadCreate(ctx, r.Sha256, readUpload)
		}
	}
	return unavailable(ctx, "no result upload declaration for this read")
}
