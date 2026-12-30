package catalog

import (
	"fmt"
	"time"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Identify durably binds a frozen command to its transaction identity. A new identity gets an initial status with no
// attempt. An existing identity with the same request digest is returned with its own admitted deadline and its
// active or latest attempt; one with another digest is an IdempotencyMismatch.
//
// Identify holds no gate. Its server time comes from the authenticated current pointer read: the admitted deadline
// must be certainly ahead of the server, it is capped at MaximumLifetime past the server time's lower bound, and the
// identity's created_at is the upper bound, a logical admission observation.
func (s *Store) Identify(ctx context.Context, args IdentityArgs) (Identity, error) {
	if err := s.begin(ctx); err != nil {
		return Identity{}, err
	}
	defer s.end()
	return s.identify(ctx, args)
}

// identify is Identify once the store is open.
func (s *Store) identify(ctx context.Context, args IdentityArgs) (Identity, error) {
	cmd := args.Command
	if !cmd.Valid() {
		return Identity{}, errors.ErrInvalidArgument(ctx, errors.New("command is not frozen"))
	}
	switch {
	case args.Deadline.IsZero() || timestamppb.New(args.Deadline).CheckValid() != nil:
		return Identity{}, errors.ErrInvalidArgument(ctx, errors.New("admitted deadline is not a valid protobuf timestamp"))
	case args.Deadline.After(cmd.Deadline()):
		return Identity{}, errors.ErrInvalidArgument(ctx, errors.New("admitted deadline is after the requested deadline"))
	}
	if err := s.prove(ctx, args.Credential, cmd.Principal()); err != nil {
		return Identity{}, err
	}
	at, err := s.observed(ctx)
	if err != nil {
		return Identity{}, err
	}
	if !at.Hi.Before(args.Deadline) {
		return Identity{}, errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded,
			errors.Join(errors.New("admitted deadline has passed or is within the server time uncertainty"), errors.ErrPermanent))
	}
	limit, err := addTime(at.Lo, s.args.MaximumLifetime)
	if err != nil {
		return Identity{}, errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	admitted := earliest(args.Deadline.UTC(), limit.UTC())
	tx, err := s.transactionID(ctx, cmd.Principal(), cmd.Key())
	if err != nil {
		return Identity{}, err
	}
	digest, err := requestDigest(ctx, cmd)
	if err != nil {
		return Identity{}, err
	}
	mode := storedMode(cmd.Mode())
	record := &storage.IdentityRecord{
		FormatVersion:     recordFormat,
		TransactionId:     string(tx),
		Catalog:           s.scopeRecord(),
		Principal:         principalRecord(cmd.Principal()),
		IdempotencyKey:    cmd.Key(),
		RequestKind:       cmd.Kind(),
		RequestDigest:     digestText(digest),
		ExecutionMode:     mode,
		RequestedDeadline: storedTime(cmd.Deadline()),
		AdmittedDeadline:  storedTime(admitted),
		CreatedAt:         storedTime(at.Hi.UTC()),
	}
	data, err := encode(ctx, record)
	if err != nil {
		return Identity{}, err
	}
	initial, err := initialStatus(ctx, tx, digest, mode)
	if err != nil {
		return Identity{}, err
	}

	id := Identity{Transaction: tx, Digest: digest, Deadline: admitted, Kind: cmd.Kind(), Mode: cmd.Mode()}
	if err := s.refresh(ctx); err != nil {
		return Identity{}, err
	}
	// Identity initialization begins its work on its first write, funding the status initialization.
	work := identityWork(tx)
	statusClass := backed(work)
	ref, created, err := s.createNew(ctx, identityName(tx), data, beginning(work, int64(len(initial))))
	switch {
	case err == nil && created:
		id.Record = ref
	case err == nil || errors.Is(err, errExists):
		// A read-back that found the identity, even holding exactly this call's bytes, cannot prove this call wrote it.
		existing, err := s.identity(ctx, tx)
		if err != nil {
			return Identity{}, err
		}
		if err := sameIdentity(ctx, existing.record, record); err != nil {
			return Identity{}, err
		}
		id.Record, id.Existing = existing.ref, true
		id.Deadline = existing.record.GetAdmittedDeadline().AsTime()
		// The status may be the identity's first missing write, after a crash between the two creates.
		statusClass = beginning(work, 0)
	default:
		return Identity{}, err
	}

	if _, err := s.create(ctx, statusName(tx), initial, statusClass); err != nil && !errors.Is(err, errExists) {
		return Identity{}, err
	}
	st, err := s.status(ctx, tx, digest, mode)
	if err != nil {
		return Identity{}, err
	}
	if a := st.active(); a != nil {
		id.Attempt = model.AttemptID(a.GetAttemptId())
	} else if a := st.latest(); a != nil {
		id.Attempt = model.AttemptID(a.GetAttemptId())
	}
	return id, nil
}

// initialStatus encodes a new identity's status record, which has no attempt.
func initialStatus(ctx context.Context, tx model.TransactionID, digest model.Digest, mode storage.ExecutionMode) ([]byte, error) {
	return encode(ctx, &storage.StatusRecord{
		FormatVersion: recordFormat, TransactionId: string(tx), RequestDigest: digestText(digest), ExecutionMode: mode,
	})
}

// storedIdentity is a transaction's immutable identity record and its reference, with the timing of its read.
type storedIdentity struct {
	record *storage.IdentityRecord
	ref    model.ObjectRef
	timing blob.Time
}

// identity reads a transaction's identity record and checks that it names the transaction in this catalog.
func (s *chainVerifier) identity(ctx context.Context, tx model.TransactionID) (storedIdentity, error) {
	record := &storage.IdentityRecord{}
	obj, err := s.readRecord(ctx, identityName(tx), record)
	if err != nil {
		return storedIdentity{}, err
	}
	if record.GetTransactionId() != string(tx) || !proto.Equal(record.GetCatalog(), s.scopeRecord()) {
		return storedIdentity{}, corrupt(ctx, "identity %s is for another transaction or catalog", tx)
	}
	return storedIdentity{record: record, ref: obj.ref, timing: obj.timing}, nil
}

// sameIdentity compares an existing identity with the one a call would create. The transaction ID binds scope,
// principal and key, so a difference there is a corrupt record; a different request is an IdempotencyMismatch.
func sameIdentity(ctx context.Context, existing, want *storage.IdentityRecord) error {
	switch {
	case !proto.Equal(existing.GetPrincipal(), want.GetPrincipal()) || existing.GetIdempotencyKey() != want.GetIdempotencyKey():
		return corrupt(ctx, "identity %s binds another principal or key", want.GetTransactionId())
	case existing.GetRequestKind() != want.GetRequestKind() || existing.GetRequestDigest() != want.GetRequestDigest() ||
		existing.GetExecutionMode() != want.GetExecutionMode() ||
		!existing.GetRequestedDeadline().AsTime().Equal(want.GetRequestedDeadline().AsTime()):
		return errors.E(ctx, errors.CatRequest, errors.TypeIdempotencyMismatch, errors.Join(
			fmt.Errorf("idempotency key of transaction %s was used for another request", want.GetTransactionId()), errors.ErrPermanent))
	}
	return nil
}

// reload reads the identity record an Identity handle names and requires it, and the command, to match the handle.
func (s *Store) reload(ctx context.Context, id Identity, cmd model.FrozenCommand) (storedIdentity, error) {
	if !cmd.Valid() {
		return storedIdentity{}, errors.ErrInvalidArgument(ctx, errors.New("command is not frozen"))
	}
	tx, err := s.transactionID(ctx, cmd.Principal(), cmd.Key())
	if err != nil {
		return storedIdentity{}, err
	}
	digest, err := requestDigest(ctx, cmd)
	if err != nil {
		return storedIdentity{}, err
	}
	if tx != id.Transaction || digest != id.Digest {
		return storedIdentity{}, errors.ErrInvalidArgument(ctx, errors.New("identity does not belong to the command"))
	}
	stored, err := s.identity(ctx, tx)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return storedIdentity{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("transaction %s has no durable identity", tx))
		}
		return storedIdentity{}, err
	}
	if !sameRef(stored.ref, id.Record) {
		return storedIdentity{}, errors.ErrInvalidArgument(ctx, errors.New("identity handle does not reference the durable identity"))
	}
	if err := stored.matchCommand(ctx, tx, digest, cmd); err != nil {
		return storedIdentity{}, err
	}
	return stored, nil
}

// matchCommand binds the observed identity to the command, independently of any caller's identity handle.
func (stored storedIdentity) matchCommand(ctx context.Context, tx model.TransactionID, digest model.Digest, cmd model.FrozenCommand) error {
	want := &storage.IdentityRecord{
		TransactionId: string(tx), Principal: principalRecord(cmd.Principal()), IdempotencyKey: cmd.Key(),
		RequestKind: cmd.Kind(), RequestDigest: digestText(digest), ExecutionMode: storedMode(cmd.Mode()),
		RequestedDeadline: storedTime(cmd.Deadline()),
	}
	return sameIdentity(ctx, stored.record, want)
}

// prove requires a fresh credential to prove principal.
func (s *Store) prove(ctx context.Context, credential auth.Credential, principal model.Principal) error {
	got, err := s.args.Dependencies.Access.Authenticate(ctx, credential)
	if err != nil {
		return err
	}
	if got != principal {
		return errors.ErrUnauthorized(ctx, errors.New("credential does not prove the command's principal"))
	}
	return nil
}

// transactionID derives H_sem(transaction_identity, {1, scope, principal, key}).
func (s *chainVerifier) transactionID(ctx context.Context, principal model.Principal, key string) (model.TransactionID, error) {
	id, err := identityDigest(ctx, s.scopeRecord(), principalRecord(principal), key)
	if err != nil {
		return "", codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	return id, nil
}

// identityDigest derives the canonical transaction ID from its scope, principal and idempotency key. The
// caller classifies invalid input according to whether it came from a command or a persisted record.
func identityDigest(ctx context.Context, scope *storage.Scope, principal *pb.Principal, key string) (model.TransactionID, error) {
	d, err := semanticDigest(ctx, kindTransactionIdentity, &storage.TransactionIdentityPreimage{
		FormatVersion: recordFormat, Catalog: scope, Principal: principal, IdempotencyKey: key,
	})
	if err != nil {
		return "", err
	}
	return model.TransactionID(digestText(d)), nil
}

// requestDigest derives H_sem(request, {1, K, CPB1(normalized request)}). The caller's normalized request is walked
// against the codec's message, payload, depth and cancellation ceilings, and its wire size bounded, before CPB1 sizes
// or copies any of it.
func requestDigest(ctx context.Context, cmd model.FrozenCommand) (model.Digest, error) {
	m := cmd.Normalized()
	if m == nil {
		return model.Digest{}, errors.ErrInvalidArgument(ctx, errors.New("command is not frozen"))
	}
	b := budget{ctx: ctx}
	if b.walk(m.ProtoReflect(), 1); b.err == nil && proto.Size(m) > maxRecordBytes {
		b.fail("normalized request is longer than %d bytes", maxRecordBytes)
	}
	if b.err != nil {
		return model.Digest{}, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, b.err)
	}
	normalized, err := cpb1(ctx, m.ProtoReflect())
	if err != nil {
		return model.Digest{}, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	d, err := semanticDigest(ctx, kindRequest, &storage.RequestPreimage{
		FormatVersion: recordFormat, RequestKind: cmd.Kind(), NormalizedRequest: normalized,
	})
	if err != nil {
		return model.Digest{}, codecError(ctx, errors.CatRequest, errors.TypeInvalidArgument, err)
	}
	return d, nil
}

// scopeRecord returns the exact persisted identity scope of this verifier.
func (s *chainVerifier) scopeRecord() *storage.Scope {
	sc := s.layout.scope
	return &storage.Scope{Account: sc.Account, Container: sc.Container, Prefix: sc.Prefix}
}

func principalRecord(p model.Principal) *pb.Principal {
	return &pb.Principal{Provider: p.Provider, TenantId: p.TenantID, SubjectId: p.SubjectID}
}

// observed reads and authenticates the current catalog and returns the server time interval its fresh read proves
// now. One stale or uncalibratable read is refreshed once.
func (s *Store) observed(ctx context.Context) (serverInterval, error) {
	var err error
	for range 2 {
		var v verified
		if v, err = s.current(ctx); err != nil {
			return serverInterval{}, err
		}
		var b serverInterval
		if b, err = v.proof.bounds(s.clock.now()); err == nil {
			return b, nil
		}
	}
	return serverInterval{}, unavailable(ctx, "catalog server time is uncertain: %w", err)
}

// timeProof calibrates a fresh read's timing for a check that needs server time but holds no gate.
func (s *Store) timeProof(ctx context.Context, t blob.Time) (serverProof, error) {
	proof, err := calibrate(t, s.args.ClockPolicy)
	if err != nil {
		return serverProof{}, unavailable(ctx, "catalog server time is uncertain: %w", err)
	}
	return proof, nil
}

// admittedDeadline bounds a registration or reservation hard deadline by the identity's admitted deadline and the
// maximum lifetime past the server time's lower bound, and requires it certainly ahead of the server time's upper
// bound. proof is calibrated from a fresh read.
func (s *Store) admittedDeadline(ctx context.Context, requested, admitted time.Time, proof serverProof) error {
	switch {
	case requested.IsZero() || timestamppb.New(requested).CheckValid() != nil:
		return errors.ErrInvalidArgument(ctx, errors.New("deadline is missing or not a valid protobuf timestamp"))
	case !admitted.IsZero() && requested.After(admitted):
		return errors.ErrInvalidArgument(ctx, errors.New("deadline is after the transaction's admitted deadline"))
	}
	b, err := proof.bounds(s.clock.now())
	if err != nil {
		return unavailable(ctx, "catalog server time is uncertain: %w", err)
	}
	limit, err := addTime(b.Lo, s.args.MaximumLifetime)
	if err != nil {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
	}
	switch {
	case requested.After(limit):
		return errors.ErrInvalidArgument(ctx, fmt.Errorf("deadline exceeds the %s maximum lifetime", s.args.MaximumLifetime))
	case !b.Hi.Before(requested):
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded,
			errors.Join(errors.New("deadline has passed or is within the server time uncertainty"), errors.ErrPermanent))
	}
	return nil
}
