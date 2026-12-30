package catalog

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"strings"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// genesisInputs are Bootstrap's verified genesis generation, its authorization and that authorization's validity
// window.
type genesisInputs struct {
	generation model.GenerationID
	auth       model.ObjectRef
	body       *storage.AuthorizationBody
}

// Bootstrap creates the empty genesis catalog an uploaded genesis authorization and generation record authorize, and
// returns its authenticated view. It is never implied by New or Current, and never resets or overwrites a catalog.
//
// It verifies the generation record and its signed authorization, and requires that authorization's validity window
// to certainly hold by the server time of a fresh read of the authorization before it writes anything; the
// validation and commit times it records are that time's upper bound. It then writes the genesis validation receipt and the genesis snapshot, provisions the
// empty lease anchors and the revision-zero lifetime registry with conditional creates that accept only identical
// existing bytes, and finally creates the current pointer only if none exists. The window is checked again before
// each send of that create. A finite window does not bound when the storage service applies a send, so success
// finally requires the window to still hold at a fresh check after the pointer is confirmed. A pointer created after
// its window ended is a genesis that may never be activated: only an authorized successor generation recovers it.
//
// A lost pointer create response is resolved by a fresh read, and the identical bytes are resent at most once while
// the pointer is still absent; an unresolved create is an IndeterminateCommit error and the pointer may still appear.
// The bytes are not retained across processes: a retry after a restart uses a fresh snapshot ID, which races any
// earlier create still in flight under the same If-None-Match condition. An existing snapshot under args.Snapshot
// fails the bootstrap. Once a current pointer exists, Bootstrap only recognizes it: the genesis pointer of exactly
// these arguments is returned after its window is checked again, and any other pointer is AlreadyExists. Recognizing
// a genesis is not quorum activation, which remains the cluster's.
func (s *Store) Bootstrap(ctx context.Context, args GenesisArgs) (View, error) {
	if err := s.begin(ctx); err != nil {
		return View{}, err
	}
	defer s.end()

	in, err := s.genesisInputs(ctx, args)
	if err != nil {
		return View{}, err
	}
	if _, err := s.get(ctx, currentName, maxRecordBytes); err == nil {
		return s.recognize(ctx, args, in)
	} else if kindOf(err) != errors.TypeNotFound {
		return View{}, err
	}
	at, err := s.window(ctx, in)
	if err != nil {
		return View{}, err
	}

	tables, graph, err := emptyDigests(ctx)
	if err != nil {
		return View{}, err
	}
	now := at.Hi.UTC()
	generationRef := &storage.Ref{Location: args.Generation.Location, Sha256: digestText(args.Generation.Digest)}
	receiptData, err := encode(ctx, &storage.GenesisValidationRecord{
		FormatVersion: recordFormat, ValidatorVersion: 1, State: storage.ValidationState_VALIDATION_STATE_VALID,
		Mode: storage.ValidationMode_VALIDATION_MODE_GENESIS, GenerationRecord: generationRef,
		FinalTableStateSha256: digestText(tables), ConstraintGraphSha256: digestText(graph), ValidatedAt: storedTime(now),
	})
	if err != nil {
		return View{}, err
	}
	receiptSum := sha256.Sum256(receiptData)
	snapshot := model.CatalogSnapshot{
		Version: snapshotFormat, ID: args.Snapshot, CommittedAt: now, Generation: in.generation,
		GenerationProof: args.Generation,
		GenesisValidation: model.ObjectRef{
			Location: s.layout.location(genesisReceiptName(digestText(receiptSum))), Digest: receiptSum,
			Size: int64(len(receiptData)),
		},
	}
	snapshotData, snapshotDigest, err := EncodeSnapshot(ctx, (&snapshot).Immutable())
	if err != nil {
		return View{}, err
	}
	registryData, err := encode(ctx, &storage.LifetimesRecord{FormatVersion: recordFormat})
	if err != nil {
		return View{}, err
	}
	pointerData, err := encode(ctx, &storage.CurrentRecord{
		FormatVersion: recordFormat,
		Pointer: &storage.CurrentRecord_Genesis{Genesis: &storage.GenesisPointer{
			SnapshotId: args.Snapshot.String(), SnapshotLocation: s.layout.location(snapshotName(args.Snapshot)),
			SnapshotSha256: digestText(snapshotDigest), GenerationRecord: generationRef,
		}},
	})
	if err != nil {
		return View{}, err
	}

	// Every genesis object is standalone growth the dispatcher admits against a fresh capacity cut.
	if err := s.refresh(ctx); err != nil {
		return View{}, err
	}
	if _, err := s.create(ctx, genesisReceiptName(digestText(receiptSum)), receiptData, standalone); err != nil {
		return View{}, err
	}
	if _, err := s.create(ctx, snapshotName(args.Snapshot), snapshotData, standalone); err != nil {
		if errors.Is(err, errExists) {
			return View{}, errors.E(ctx, errors.CatCatalog, errors.TypeAlreadyExists,
				errors.Join(fmt.Errorf("genesis snapshot %s already exists; a snapshot ID is never reused", args.Snapshot), errors.ErrPermanent))
		}
		return View{}, err
	}
	for _, provision := range []struct {
		rel  string
		data []byte
	}{{publicationName, []byte{}}, {gcLeaseName, []byte{}}, {lifetimesName, registryData}} {
		if _, err := s.create(ctx, provision.rel, provision.data, standalone); err != nil {
			if errors.Is(err, errExists) {
				return View{}, errors.E(ctx, errors.CatCatalog, errors.TypeAlreadyExists, errors.Join(
					fmt.Errorf("existing control state %s is not the empty genesis provision; bootstrap never overwrites it", provision.rel),
					errors.ErrPermanent))
			}
			return View{}, err
		}
	}
	if err := s.createPointer(ctx, in, pointerData); err != nil {
		return View{}, err
	}
	return s.recognize(ctx, args, in)
}

// genesisInputs validates Bootstrap's arguments and verifies the genesis generation and its signed authorization.
func (s *Store) genesisInputs(ctx context.Context, args GenesisArgs) (genesisInputs, error) {
	invalid := func(format string, a ...any) (genesisInputs, error) {
		return genesisInputs{}, errors.ErrInvalidArgument(ctx, fmt.Errorf(format, a...))
	}
	if args.Snapshot.IsZero() {
		return invalid("genesis snapshot ID is the nil UUID")
	}
	rel, ok := s.layout.relative(args.Generation.Location)
	parts := strings.Split(strings.TrimPrefix(rel, "control/generations/"), "/")
	var generation model.GenerationID
	if ok && len(parts) == 2 {
		generation, ok = parseID[model.GenerationID](parts[0])
	}
	if !ok || len(parts) != 2 || rel != generationName(generation, digestText(args.Generation.Digest)) {
		return invalid("generation reference %s is not a generation record of this catalog", args.Generation.Location)
	}
	record, err := s.generation(ctx, generation, args.Generation)
	if err != nil {
		return genesisInputs{}, err
	}
	authRef := record.authorization
	switch {
	case !record.genesis():
		return invalid("generation %s is not a genesis generation", generation)
	case !sameRef(authRef, args.Authorization):
		return invalid("generation %s is authorized by %s, not %s", generation, authRef.Location, args.Authorization.Location)
	}
	auth := &storage.AuthorizationRecord{}
	if _, err := s.readRefRecord(ctx, "authorization", authRef, "", auth); err != nil {
		return genesisInputs{}, err
	}
	return genesisInputs{generation: generation, auth: authRef, body: auth.GetBody()}, nil
}

// window requires the genesis authorization's validity window to certainly hold now: the server time a fresh read of
// the authorization calibrates is strictly after its start and strictly before its end. It returns that time.
func (s *Store) window(ctx context.Context, in genesisInputs) (serverInterval, error) {
	obj, err := s.readRef(ctx, "authorization", in.auth, "", maxRecordBytes)
	if err != nil {
		return serverInterval{}, err
	}
	proof, err := s.timeProof(ctx, obj.timing)
	if err != nil {
		return serverInterval{}, err
	}
	b, err := proof.bounds(s.clock.now())
	if err != nil {
		return serverInterval{}, unavailable(ctx, "catalog server time is uncertain: %w", err)
	}
	if b.Lo.After(in.body.GetNotBefore().AsTime()) && b.Hi.Before(in.body.GetExpiresAt().AsTime()) {
		return b, nil
	}
	return serverInterval{}, errors.E(ctx, errors.CatCatalog, errors.TypePreconditionFailed, errors.Join(
		fmt.Errorf("now is not certainly within genesis authorization %s's validity window", in.body.GetAuthorizationId()),
		errors.ErrPermanent))
}

// createPointer creates the genesis current pointer only if none exists. The window is checked before each send; an
// ambiguous send is resolved by a fresh read and resent once with identical bytes while the pointer is still absent.
// A failure of the window check, resend or readback does not resolve an earlier ambiguous send.
func (s *Store) createPointer(ctx context.Context, in genesisInputs, data []byte) error {
	var pending error
	for {
		if _, err := s.window(ctx, in); err != nil {
			if pending == nil {
				return err
			}
			return errors.Join(pending, err)
		}
		_, err := s.put(ctx, currentName, data, "", blob.LeaseID{}, standalone)
		if err == nil {
			return nil
		}
		ambiguous := kindOf(err) == errors.TypeIndeterminateCommit
		switch kindOf(err) {
		case errors.TypePreconditionFailed, errors.TypeAlreadyExists, errors.TypeIndeterminateCommit:
		default:
			if pending != nil {
				return errors.Join(pending, err)
			}
			return err
		}
		obj, rerr := s.get(ctx, currentName, maxRecordBytes)
		switch {
		case rerr == nil && bytes.Equal(obj.data, data):
			return nil
		case rerr == nil:
			return errors.E(ctx, errors.CatCatalog, errors.TypeAlreadyExists,
				errors.Join(errors.New("another current pointer was created first"), errors.ErrPermanent))
		case pending != nil:
			return errors.Join(pending, err, rerr)
		case kindOf(rerr) != errors.TypeNotFound && ambiguous:
			return errors.Join(err, rerr)
		case kindOf(rerr) != errors.TypeNotFound:
			return rerr
		case !ambiguous:
			return indeterminate(ctx, fmt.Errorf("the genesis pointer create is unresolved: %w", err))
		}
		pending = err
	}
}

// recognize returns the authenticated current view if it is exactly the genesis args describe and the authorization's
// window still holds.
func (s *Store) recognize(ctx context.Context, args GenesisArgs, in genesisInputs) (View, error) {
	v, err := s.current(ctx)
	if err != nil {
		return View{}, err
	}
	p := v.view.Pointer
	if p.Sequence != 0 || p.SnapshotID != args.Snapshot || !sameRef(p.GenerationProof, args.Generation) {
		return View{}, errors.E(ctx, errors.CatCatalog, errors.TypeAlreadyExists,
			errors.Join(errors.New("the catalog is already bootstrapped by another genesis"), errors.ErrPermanent))
	}
	if _, err := s.window(ctx, in); err != nil {
		if kindOf(err) != errors.TypePreconditionFailed {
			return View{}, err
		}
		return View{}, errors.E(ctx, errors.CatCatalog, errors.TypePreconditionFailed, errors.Join(fmt.Errorf(
			"genesis %s exists but its authorization window has ended; it must not be activated and only an authorized "+
				"successor generation recovers it: %w", args.Snapshot, err), errors.ErrPermanent))
	}
	return v.view, nil
}
