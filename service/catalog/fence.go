package catalog

import (
	"crypto/sha256"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// maxLinks bounds the cache of verified snapshot links.
const maxLinks = 1 << 16

// link is one verified snapshot of a hash-linked ancestry, with what resolution compares.
type link struct {
	id       model.SnapshotID
	digest   model.Digest
	sequence uint64
	tx       model.TransactionID
	attempt  model.AttemptID
	proposal model.Digest
	parentID model.SnapshotID
	parent   model.Digest
}

func linkOf(snapshot *model.ImCatalogSnapshot, digest model.Digest) link {
	return link{
		id: snapshot.GetID(), digest: digest, sequence: snapshot.GetSequence(), tx: snapshot.GetTransaction(),
		attempt: snapshot.GetAttempt(), proposal: snapshot.GetProposalDigest(), parentID: snapshot.GetParentID(),
		parent: snapshot.GetParent().Digest,
	}
}

// ref is the link's snapshot reference in the catalog layout.
func (s *chainVerifier) ref(l link) *storage.SnapshotRef {
	return &storage.SnapshotRef{
		SnapshotId: l.id.String(), Location: s.layout.location(snapshotName(l.id)), Sha256: digestText(l.digest), Sequence: l.sequence,
	}
}

// lineage returns the verified hash-linked ancestry of from, whose bytes have digest, from it down to the snapshot at
// sequence base inclusive. Snapshot bytes are content addressed, so a link verified once is cached by its digest.
func (s *chainVerifier) lineage(ctx context.Context, from model.ImCatalogSnapshot, digest model.Digest, base uint64) ([]link, error) {
	cur := linkOf(&from, digest)
	if cur.sequence < base {
		return nil, corrupt(ctx, "current snapshot %s at sequence %d precedes base sequence %d", cur.id, cur.sequence, base)
	}
	links := make([]link, 0, min(cur.sequence-base+1, 1024))
	links = append(links, cur)
	for cur.sequence > base {
		if ctx.Err() != nil {
			return nil, sectionEnd(ctx)
		}
		s.mu.Lock()
		next, ok := s.links[cur.parent]
		s.mu.Unlock()
		if !ok || next.id != cur.parentID {
			ref := model.ObjectRef{Location: s.layout.location(snapshotName(cur.parentID)), Digest: cur.parent}
			parent, err := s.readSnapshot(ctx, "parent snapshot", cur.parentID, ref)
			if err != nil {
				return nil, err
			}
			next = linkOf(&parent, cur.parent)
			s.mu.Lock()
			if len(s.links) >= maxLinks {
				clear(s.links)
			}
			s.links[cur.parent] = next
			s.mu.Unlock()
		}
		if next.sequence+1 != cur.sequence {
			return nil, corrupt(ctx, "snapshot %s at sequence %d has parent %s at sequence %d", cur.id, cur.sequence, next.id, next.sequence)
		}
		cur = next
		links = append(links, cur)
	}
	return links, nil
}

// closeAttempt closes the live registration of a transaction attempt, if any.
func closeAttempt(r registry, tx model.TransactionID, n model.AttemptID) {
	if g := r.attempt(tx, n); g != nil {
		g.State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
	}
}

// resolve terminally resolves a transaction attempt and closes its registration in r; the caller saves r.
//
// An attempt that is already terminal has its registration closed only once proven verifies its retained evidence:
// missing or mismatched evidence is a permanent CorruptMetadata, an unavailable read passes through, and either leaves r
// unchanged so the registration keeps protecting what the attempt may have published or read. A verified failure's
// stored reason is its outcome, not an error.
//
// An admitting attempt fails admission with cause. A publication attempt beyond admission is fenced by the section's
// fresh current-pointer lease: once it is held no earlier publication lease can install a pointer, so the verified
// ancestry from the current snapshot down to the attempt's base decides the outcome. A read-only attempt beyond
// admission fails with cause once its I/O stopped: the caller asserts stopped after joining it, and otherwise its
// registration must be gone or certainly expired. A nonterminal outcome a write left ambiguous stays unresolved. The
// status is read afresh under the section's fence, and its terminal write is required completion of the attempt's
// work, which the dispatcher reconciles once the section ends.
func (sec *section) resolve(r registry, tx model.TransactionID, n model.AttemptID, cause error, stopped bool) error {
	s, ctx := sec.s, sec.ctx
	identity, err := s.identity(ctx, tx)
	if err != nil {
		if kindOf(err) == errors.TypeNotFound {
			return corrupt(ctx, "attempt %d of transaction %s has no identity", n, tx)
		}
		return err
	}
	digest, err := digestOf(ctx, identity.record.GetRequestDigest())
	if err != nil {
		return err
	}
	mode := identity.record.GetExecutionMode()
	st, err := s.status(ctx, tx, digest, mode)
	if err != nil {
		return err
	}
	a := st.get(n)
	if a == nil {
		return corrupt(ctx, "transaction %s has no attempt %d to resolve", tx, n)
	}
	if terminal(a) {
		if err := s.proven(ctx, st, a, identity); err != nil {
			return err
		}
		closeAttempt(r, tx, n)
		return nil
	}
	now, err := sec.now()
	if err != nil {
		return err
	}
	switch {
	case a.GetPhase() == storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING:
		st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED, now)
		a.Reason = reason(cause)
	default:
		intent, err := s.ocIdentityIntent(ctx, st, a, identity)
		if err != nil {
			return err
		}
		if mode == storage.ExecutionMode_EXECUTION_MODE_PUBLICATION {
			if err := sec.fence(&st, a, intent, cause); err != nil {
				return err
			}
			break
		}
		if g := r.attempt(tx, n); !stopped && g != nil && g.GetState() != storage.RegistrationState_REGISTRATION_STATE_CLOSED {
			gone, err := sec.expired(g.GetExpiresAt().AsTime())
			if err != nil {
				return err
			}
			if !gone {
				return unavailable(ctx, "durable read attempt %d of transaction %s is still live", n, tx)
			}
		}
		st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED, now)
		a.Reason = reason(cause)
		a.ReadStop = &storage.ReadStop{
			RegistrationId: intent.GetRegistrationId(), Incarnation: intent.GetRegistrationIncarnation(),
			RegistryRevision: r.record.GetRevision(), StoppedAt: storedTime(now),
		}
	}
	work := attemptWork(tx, n)
	if err := sec.saveStatus(&st, backed(work)); err != nil {
		return err
	}
	sec.settle(work)
	closeAttempt(r, tx, n)
	return nil
}

// intent reads the intent an admitted attempt's execution state references and requires it to bind that state.
func (s *chainVerifier) intent(ctx context.Context, tx model.TransactionID, a *storage.AttemptStatus) (*storage.IntentRecord, error) {
	n := model.AttemptID(a.GetAttemptId())
	execution := a.GetExecution()
	ref, err := storageRef(ctx, execution.GetIntent())
	if err != nil {
		return nil, err
	}
	intent := &storage.IntentRecord{}
	if _, err := s.readRefRecord(ctx, "intent", ref, intentName(tx, n), intent); err != nil {
		return nil, err
	}
	if intent.GetTransactionId() != string(tx) || intent.GetAttemptId() != uint64(n) || intent.GetBaseEtag() != execution.GetBaseEtag() ||
		intent.GetRegistrationId() != execution.GetRegistrationId() {
		return nil, corrupt(ctx, "intent of attempt %d of transaction %s does not bind its execution state", n, tx)
	}
	return intent, nil
}

// fence decides a publication attempt's outcome under the section's fresh pointer lease and records it in st. It
// records only an outcome that outcome's verification of the same evidence accepts: intent is verified by the caller,
// a capability's proposal before the pointer is read, and the decision against the fence evidence it retains.
func (sec *section) fence(st *status, a *storage.AttemptStatus, intent *storage.IntentRecord, cause error) error {
	s, ctx := sec.s, sec.ctx
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(a.GetAttemptId())
	if sec.pointer.rel == "" {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("publication resolution requires the pointer lease"))
	}
	base := intent.GetBase()
	var proposal *storage.ProposalRecord
	if a.GetCapability() != nil {
		var err error
		if proposal, err = s.ocProposal(ctx, *st, a, intent); err != nil {
			return err
		}
	}

	v, err := s.authenticated(ctx)
	if err != nil {
		return err
	}
	links, published, err := s.ancestry(ctx, v, a, intent)
	if err != nil {
		return err
	}

	// The observation is the server time's upper bound after the pointer was read.
	now, err := sec.now()
	if err != nil {
		return err
	}
	sum := sha256.Sum256(v.pointer.data)
	evidence := &storage.FenceEvidence{
		LeaseId: uuid.UUID(sec.pointer.id).String(), PointerEtag: string(v.view.ETag), PointerBytes: v.pointer.data,
		PointerSha256: digestText(sum), ObservedAt: storedTime(now),
	}
	for _, l := range links {
		evidence.Ancestry = append(evidence.Ancestry, s.ref(l))
	}
	changed := string(v.view.ETag) != a.GetExecution().GetBaseEtag()
	switch {
	case published == nil && a.GetCapability() != nil && len(links) > 2:
		// Under the exclusive publication lane, no successor reserves or publishes before this nonterminal attempt is
		// resolved, so the current snapshot is its base or the base's sole child. Anything else is not proof that a
		// capable attempt did not publish. An attempt without a capability never could.
		return corrupt(ctx, "attempt %d of transaction %s is unresolved while %d snapshots succeeded its base", n, tx, len(links)-1)
	case published != nil:
		expires, err := addTime(now, s.args.Retention.ResultPayload)
		if err != nil {
			return errors.E(ctx, errors.CatInternal, errors.TypeInternal, err)
		}
		st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_COMMITTED, now)
		a.Result = &storage.AttemptResult{Result: proposal.GetPreimage().GetResult(), ExpiresAt: storedTime(expires.UTC())}
	case a.GetCapability() == nil || !changed:
		st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED, now)
		a.Reason = reason(cause)
	case len(links) >= 2:
		st.finish(a, storage.AttemptOutcome_ATTEMPT_OUTCOME_CONFLICTED, now)
	default:
		return corrupt(ctx, "current pointer of base %s changed without a new snapshot", base.GetSnapshotId())
	}
	a.FenceEvidence = evidence
	_, err = s.ocFencedBy(ctx, *st, a, intent, proposal, v)
	return err
}

// ancestry returns the verified ancestry from the snapshot v authenticates down to attempt a's base inclusive, and the
// link in it that publishes a, if any. A snapshot that publishes a's transaction without a's attempt and capability
// digest is corrupt, as is an ancestry that does not reach the base. It reads only immutable snapshots.
func (s *chainVerifier) ancestry(ctx context.Context, v verified, a *storage.AttemptStatus, intent *storage.IntentRecord) ([]link, *link, error) {
	tx, n := model.TransactionID(intent.GetTransactionId()), model.AttemptID(a.GetAttemptId())
	base := intent.GetBase()
	links, err := s.lineage(ctx, v.view.Snapshot, v.digest, base.GetSequence())
	if err != nil {
		return nil, nil, err
	}
	if last := s.ref(links[len(links)-1]); last.GetSnapshotId() != base.GetSnapshotId() || last.GetLocation() != base.GetLocation() ||
		last.GetSha256() != base.GetSha256() {
		return nil, nil, corrupt(ctx, "base of attempt %d of transaction %s is not in the current ancestry", n, tx)
	}
	var published *link
	for i := range links[:len(links)-1] {
		if links[i].tx != tx {
			continue
		}
		capability := a.GetCapability()
		if links[i].attempt != n || capability == nil || digestText(links[i].proposal) != capability.GetProposalDigest() {
			return nil, nil, corrupt(ctx, "snapshot %s publishes transaction %s without attempt %d's capability", links[i].id, tx, n)
		}
		published = &links[i]
	}
	return links, published, nil
}

// visible returns publication attempt a's Committed outcome when the verified ancestry from the snapshot v
// authenticates proves a published, checked against a's capability and its verified proposal, which is nil only when
// a has no capability; ok is false when that ancestry holds no publication of a. A status read before v's pointer may
// lack the capability of a publication v shows, so callers pass a status read after it. A live reservation or a busy
// fence never hides a visible publication, so callers ask before concluding an outcome is unknown. It reads only
// immutable records, holds no lease and writes nothing; v is an authenticated view.
func (s *Store) visible(ctx context.Context, v verified, a *storage.AttemptStatus, intent *storage.IntentRecord, proposal *storage.ProposalRecord) (model.TransactionResult, bool, error) {
	_, l, err := s.ancestry(ctx, v, a, intent)
	if err != nil || l == nil {
		return model.TransactionResult{}, false, err
	}
	out, err := ocCommitted(ctx, model.AttemptID(a.GetAttemptId()), proposal, l)
	if err != nil {
		return model.TransactionResult{}, false, err
	}
	return out, true, nil
}
