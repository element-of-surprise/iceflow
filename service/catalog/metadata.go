package catalog

import (
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/concurrency/sync"
)

// Metadata reads authenticated catalog records. Its methods do not pin data or authorize a caller.
type Metadata interface {
	// Current verifies the pointer and returns the committed snapshot it names.
	Current(context.Context) (View, error)
	// At resolves an exact committed ancestor of a freshly verified current pointer.
	At(context.Context, model.SnapshotID) (model.ImCatalogSnapshot, error)
	// AtRecord also returns the exact verified ancestor record's location and digest from the same observation.
	AtRecord(context.Context, model.SnapshotID) (model.ImCatalogSnapshot, model.ObjectKey, error)
}

// MetadataReader adds a caller's own evidenced outcomes to verified snapshot reads. It has no write capability.
type MetadataReader interface {
	Metadata
	// ReadOutcome returns a durable read's state or a verified terminal publication outcome after authenticating
	// credential afresh. With ObserveHeadCommit it can also prove an installed committing attempt at the exact
	// current pointer. It never returns rows, starts work, fences an attempt or records its outcome.
	ReadOutcome(ctx context.Context, credential auth.Credential, key string) (model.Receipt, error)
}

// MetadataArgs supplies the verification policy and the reader's only storage capability.
type MetadataArgs struct {
	// Scope must match the signed generation authorization and the Blob client's configured scope.
	Scope Scope
	// Signatures verifies authorizations against deployment trust roots.
	Signatures SignatureVerifier
	// Get reads a canonical location in Scope and transfers the response body to the reader.
	Get func(context.Context, string) (blob.Object, error)
	// Clock is the configured server clock policy. The reader grants no lease or time-based authority.
	Clock ClockPolicy
	// Authenticator is required only for ReadOutcome. Snapshot reads do not consult it.
	Authenticator auth.Authenticator
	// ObserveHeadCommit opts into positive evidence of an unacknowledged, still-committing publication whose
	// exact proposal pointer was read as the authenticated head. False requires retained terminal status.
	ObserveHeadCommit bool
}

// validate checks all metadata verification dependencies without I/O.
func (a MetadataArgs) validate(ctx context.Context) error {
	if dependency.Missing(a.Signatures) || a.Get == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("catalog metadata requires signature verification and Blob Get"))
	}
	if a.Authenticator != nil && dependency.Missing(a.Authenticator) {
		return errors.ErrInvalidArgument(ctx, errors.New("catalog metadata authenticator is a typed nil"))
	}
	if err := a.Scope.Validate(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	return a.Clock.Validate(ctx)
}

// chainVerifier authenticates committed catalog ancestry with only a Get capability. Its mutex guards the chain
// and generation caches; a full Store also uses it for the Store's own state. It must not be copied after use.
type chainVerifier struct {
	layout      layout
	getBlob     func(context.Context, string) (blob.Object, error)
	signatures  SignatureVerifier
	clockPolicy ClockPolicy
	mu          sync.Mutex
	chain       chainHead
	generations map[model.Digest]generationRecord
	// links caches only verified, content-addressed ancestor links for checking retained fence evidence.
	links map[model.Digest]link
}

// newChainVerifier initializes a verifier with validated inputs. Full stores always pass their dispatcher's Get.
func newChainVerifier(args MetadataArgs) chainVerifier {
	return chainVerifier{layout: newLayout(args.Scope), getBlob: args.Get, signatures: args.Signatures,
		clockPolicy: args.Clock, generations: map[model.Digest]generationRecord{}, links: map[model.Digest]link{}}
}

// metadata exposes only verified catalog reads, without a Store or a control attachment.
type metadata struct {
	verifier      chainVerifier
	authenticator auth.Authenticator
	headCommit    bool
}

// NewMetadata builds a concurrent, GET-only reader of an existing signed catalog. It does not initialize a catalog,
// start jobs, register readers, touch storage or take ownership of the supplied clients. An already-done context
// takes precedence over configuration validation.
func NewMetadata(ctx context.Context, args MetadataArgs) (MetadataReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(ctx); err != nil {
		return nil, err
	}
	return &metadata{verifier: newChainVerifier(args), authenticator: args.Authenticator, headCommit: args.ObserveHeadCommit}, nil
}

// Current reads the authenticated head without participating in retention or lifetime accounting.
func (m *metadata) Current(ctx context.Context) (View, error) {
	v, err := m.verifier.authenticated(ctx)
	return v.view, err
}

// At reads a committed ancestor without interpreting its existence as retention of any table file.
func (m *metadata) At(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, error) {
	snapshot, _, err := m.AtRecord(ctx, id)
	return snapshot, err
}

// AtRecord returns the verified ancestor and its exact record key without registering a reader.
func (m *metadata) AtRecord(ctx context.Context, id model.SnapshotID) (model.ImCatalogSnapshot, model.ObjectKey, error) {
	if id.IsZero() {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, errors.ErrInvalidArgument(ctx, errors.New("snapshot ID is the nil UUID"))
	}
	v, err := m.verifier.authenticated(ctx)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, err
	}
	snapshot, digest, err := m.verifier.ancestor(ctx, v.view.Snapshot, v.digest, id)
	if err != nil {
		return model.ImCatalogSnapshot{}, model.ObjectKey{}, err
	}
	return snapshot, model.NewObjectKey(m.verifier.layout.location(snapshotName(id)), digest), nil
}
