package catalog

import (
	"fmt"
	"math"
	"strings"
	"uuid"

	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
)

// ControlAttachArgs binds a catalog process to the dispatcher of its scope.
type ControlAttachArgs struct {
	Scope Scope
	// Incarnation is the attaching catalog process's fresh canonical UUID.
	Incarnation string
	// RetainedControlBytes is the scope's retained-control ceiling the dispatcher already enforces. Attach rejects a
	// different value rather than changing the scope's policy.
	RetainedControlBytes int64
}

// ControlDispatcher is the stateful, crash-recoverable dispatch domain that owns every write to the catalog's counted
// control prefixes in its scope. It is a composition precondition: the catalog never writes control state any other
// way. Attach performs no Blob I/O; the client it returns admits nothing until the dispatcher's shared recovery
// completes.
type ControlDispatcher interface {
	Attach(ControlAttachArgs) (ControlClient, error)
}

// ControlIO is the catalog's Blob I/O other than writes, through its attached client.
type ControlIO interface {
	Get(context.Context, string) (blob.Object, error)
	List(context.Context, string, func(blob.ObjectInfo) error) error
	Delete(context.Context, string, blob.ETag) error
	AcquireLease(context.Context, blob.LeaseArgs) (blob.Time, error)
	RenewLease(context.Context, string, blob.LeaseID) (blob.Time, error)
	ReleaseLease(context.Context, string, blob.LeaseID) error
}

// ControlWork is the work a control write belongs to. A nonempty Transaction with a zero Attempt is the
// transaction's identity and status initialization; a positive Attempt is an allocated attempt. The zero ControlWork
// is standalone growth or scope-funded maintenance of a scope anchor.
type ControlWork struct {
	Transaction model.TransactionID
	Attempt     model.AttemptID
}

// ControlUse is how the dispatcher admits a control write.
type ControlUse uint8

const (
	// ControlUseUnknown is the invalid zero ControlUse.
	ControlUseUnknown ControlUse = iota
	// ControlNewGrowth is ordinary growth, admitted against a fresh observation of the scope's retained bytes.
	ControlNewGrowth
	// ControlRequired is backed completion of enrolled work, or bounded maintenance of a scope anchor.
	ControlRequired
)

// ControlCompletionBudget is the retained growth a beginning write reserves for its work's later required writes.
type ControlCompletionBudget struct {
	RetainedBytes int64
}

// ControlWrite is one physical conditional write. ID is fresh for every physical send: the dispatcher never sends a
// repeated ID again, and rejects one that names another request.
type ControlWrite struct {
	ID   uuid.UUID
	Work ControlWork
	Use  ControlUse
	// Begin atomically enrolls Work and its completion budget with this, its first write. Only new growth begins.
	Begin *ControlCompletionBudget
	// RenewReader identifies a reader renewal, including when the new expiry equals the old one.
	// This selector grants no authority; a dispatcher must verify the registration and the exact transition.
	// All other writes leave it zero.
	RenewReader model.RegistrationID
	// RegisterRead names the registration a durable read is installing. It is a selector, not a grant.
	// The dispatcher verifies the exact added reader against this attempt's confirmed intent.
	RegisterRead model.RegistrationID
	Put          blob.PutArgs
}

// ControlClient is a catalog process's attachment to its scope's dispatcher.
type ControlClient interface {
	ControlIO
	// Refresh installs a synchronized observation of the scope's retained bytes. It grants no permit.
	Refresh(context.Context) error
	// Write authoritatively admits and dispatches one write, and returns the Put's own result or error.
	Write(context.Context, ControlWrite) (blob.WriteResult, error)
	// Reconcile settles the work's pending effects from evidence the dispatcher obtains itself.
	Reconcile(context.Context, ControlWork) error
	// Close joins the client's calls. It retains every pending effect.
	Close(context.Context) error
}

// attemptBudget is the completion budget an allocated attempt begins with: the remaining retained-growth envelope of
// the transaction's mutable status record, which can never exceed maxRecordBytes. It is not a charge for each physical
// write: a required status write grows the record only by its difference from the version it replaces. An attempt
// whose budget the scope cannot fund is refused before its allocation is sent.
const attemptBudget = int64(maxRecordBytes)

// writeClass is how the dispatcher admits one control write.
type writeClass struct {
	work     ControlWork
	use      ControlUse
	begin    *ControlCompletionBudget
	renew    model.RegistrationID
	register model.RegistrationID
}

// standalone is growth that belongs to no transaction work.
var standalone = writeClass{use: ControlNewGrowth}

// anchor is scope-funded maintenance of the lifetime registry that does not admit a new registration or sweep.
var anchor = writeClass{use: ControlRequired}

func identityWork(tx model.TransactionID) ControlWork { return ControlWork{Transaction: tx} }

func attemptWork(tx model.TransactionID, n model.AttemptID) ControlWork {
	return ControlWork{Transaction: tx, Attempt: n}
}

// growth is ordinary growth of enrolled work, or standalone growth for the zero work.
func growth(work ControlWork) writeClass { return writeClass{work: work, use: ControlNewGrowth} }

// beginning is new growth that enrolls work with a completion budget.
func beginning(work ControlWork, budget int64) writeClass {
	return writeClass{work: work, use: ControlNewGrowth, begin: &ControlCompletionBudget{RetainedBytes: budget}}
}

// backed is a required completion write of enrolled work.
func backed(work ControlWork) writeClass { return writeClass{work: work, use: ControlRequired} }

// attach validates the dispatcher's client for args.
func attach(ctx context.Context, args NewArgs) (ControlClient, error) {
	client, err := args.Dependencies.Control.Attach(ControlAttachArgs{
		Scope: args.Scope, Incarnation: args.Incarnation, RetainedControlBytes: args.RetainedControlBytes,
	})
	switch {
	case err != nil:
		return nil, err
	case dependency.Missing(client):
		return nil, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("the control dispatcher attached no client"))
	}
	return client, nil
}

// refresh prepares the dispatcher's observation of the scope's retained bytes before an operation that may grow
// them. It runs before any section so it never spends a section's budget; a refusal is never retried here.
func (s *Store) refresh(ctx context.Context) error {
	err := s.control.Refresh(ctx)
	switch {
	case err == nil:
		return nil
	case kindOf(err) != errors.TypeUnknown:
		return err
	case errors.Is(err, context.Canceled), errors.Is(err, context.DeadlineExceeded):
		return contextError(ctx, err)
	}
	return unavailable(ctx, "observing the catalog's retained control bytes: %w", err)
}

// reconcile asks the dispatcher to settle a work whose terminal status this process confirmed saved. It runs even
// after ctx ends and never changes the outcome: a failure is logged and the effects stay pending.
func (s *Store) reconcile(ctx context.Context, work ControlWork) {
	ctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), cleanupTimeout)
	defer cancel()
	if err := s.control.Reconcile(ctx, work); err != nil {
		context.Log(ctx).Warn("catalog: reconciling control writes failed", "transaction", string(work.Transaction),
			"attempt", uint64(work.Attempt), "error", err)
	}
}

// terminalHeadroom is the encoded size of a terminal attempt entry in layout l holding every fixed-shape evidence field
// at its largest, with empty ETags and no typed reason detail, plus overhead for the record's revision and the entry's
// length prefix. Allocation and preparation require the complete status record, with its prior attempts, to leave
// this room below maxRecordBytes. Variable evidence is never truncated: a terminal write that still does not fit fails
// explicitly and leaves the attempt unresolved and protected.
func terminalHeadroom(l layout) (int64, error) {
	const id = "ffffffff-ffff-ffff-ffff-ffffffffffff"
	tx, n := model.TransactionID(id), model.AttemptID(math.MaxUint64)
	sha := strings.Repeat("f", 64)
	at := &timestamppb.Timestamp{Seconds: 253402300799, Nanos: 999999999}
	snapshot := &storage.SnapshotRef{
		SnapshotId: id, Location: l.location(snapshotName(model.SnapshotID(uuid.Max()))), Sha256: sha, Sequence: math.MaxUint64,
	}
	pointer, err := proto.Marshal(&storage.CurrentRecord{
		FormatVersion: math.MaxUint32,
		Pointer: &storage.CurrentRecord_Published{Published: &storage.PublishedPointer{
			Body: &storage.PointerBody{
				SnapshotId: id, SnapshotLocation: snapshot.GetLocation(), Sequence: math.MaxUint64, TransactionId: id,
				AttemptId: math.MaxUint64, RequestDigest: sha,
				GenerationRecord: &storage.Ref{Location: l.location(generationName(model.GenerationID(uuid.Max()), sha)), Sha256: sha},
			},
			SnapshotSha256: sha, ProposalDigest: sha,
		}},
	})
	if err != nil {
		return 0, err
	}
	enum := int32(math.MaxInt32)
	entry := &storage.AttemptStatus{
		AttemptId: math.MaxUint64, Phase: storage.AttemptPhase(enum), Outcome: storage.AttemptOutcome(enum),
		MayPublish: true, UpdatedAt: at,
		Execution: &storage.AttemptExecution{
			Intent: &storage.Ref{Location: l.location(intentName(tx, n)), Sha256: sha}, RegistrationId: id,
		},
		Capability: &storage.PublicationCapability{
			Proposal: &storage.Ref{Location: l.location(proposalName(tx, n)), Sha256: sha}, ProposalDigest: sha,
			PublicationLeaseId: id,
		},
		Result: &storage.AttemptResult{Result: &storage.Ref{Location: l.location(resultName(tx, n)), Sha256: sha}, ExpiresAt: at},
		CommitAck: &storage.CommitAck{
			PublicationLeaseId: id, PointerSha256: sha, Snapshot: snapshot, SentAt: at, ReceivedAt: at, ServerTime: at,
		},
		FenceEvidence: &storage.FenceEvidence{
			LeaseId: id, PointerBytes: pointer, PointerSha256: sha, Ancestry: []*storage.SnapshotRef{snapshot, snapshot},
			ObservedAt: at,
		},
		Reason: &pb.ErrorDetail{Kind: pb.ErrorKind(enum), Permanent: true, Category: pb.ErrorCategory(enum)},
		ReadCompletion: &storage.ReadCompletion{
			RegistrationId: id, Incarnation: id, RootSnapshot: snapshot, RegistryRevision: math.MaxUint64, CompletedAt: at,
		},
		ReadStop: &storage.ReadStop{RegistrationId: id, Incarnation: id, RegistryRevision: math.MaxUint64, StoppedAt: at},
	}
	return int64(proto.Size(entry)) + recordOverhead, nil
}

// recordOverhead covers a status record's revision and an entry's length prefix.
const recordOverhead = 32

// room requires st's complete record, with its prior attempts, to leave headroom below maxRecordBytes.
func (st *status) room(ctx context.Context, headroom int64) error {
	size := int64(proto.Size(st.record))
	if size > int64(maxRecordBytes)-headroom {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(
			fmt.Errorf("transaction %s's status record of %d bytes leaves no room for another attempt's terminal evidence", st.tx, size),
			errors.ErrPermanent))
	}
	return nil
}
