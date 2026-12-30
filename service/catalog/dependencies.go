package catalog

import (
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	dependency "github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// Dependencies are the trusted policy providers a catalog requires. None has a permissive default.
type Dependencies struct {
	Signatures SignatureVerifier
	Access     AccessChecker
	Publishers PublisherChecker
	Closure    ClosureResolver
	// Control is the scope's stateful control dispatcher, through which the catalog performs all of its Blob I/O.
	Control ControlDispatcher
}

// validate requires every provider, including a non-nil concrete implementation behind each interface.
func (d Dependencies) validate() error {
	if dependency.Missing(d.Signatures) || dependency.Missing(d.Access) || dependency.Missing(d.Publishers) ||
		dependency.Missing(d.Closure) || dependency.Missing(d.Control) {
		return errors.New("Signatures, Access, Publishers, Closure and Control dependencies are required")
	}
	return nil
}

// SignatureCheck is one detached compact JWS signature over an authorization. The catalog has already parsed and
// restricted the protected header to exactly alg and kid and built the signing input from the record's own body.
type SignatureCheck struct {
	// Algorithm and KeyID are the protected header's alg and kid.
	Algorithm string
	KeyID     string
	// SigningInput is the exact JWS signing input: the base64url protected header, a period and the base64url payload.
	SigningInput []byte
	// Signature is the decoded signature.
	Signature []byte
}

// SignatureVerifier verifies authorization signatures against trusted deployment policy. It returns nil only when
// the algorithm and key are trusted together and the signature verifies.
type SignatureVerifier interface {
	VerifySignature(context.Context, SignatureCheck) error
}

// ReadCheck asks whether a principal may read sources under the current catalog's grants.
type ReadCheck struct {
	Principal model.Principal
	Sources   immutable.Slice[model.TableID]
	Current   model.ImCatalogSnapshot
}

// ExecuteCheck asks whether a principal may execute a frozen command under the current catalog's grants.
type ExecuteCheck struct {
	Principal model.Principal
	Command   model.FrozenCommand
	Plan      ExecutionPlan
	Current   model.ImCatalogSnapshot
}

// AdministerCheck asks whether a principal may look up another principal's transaction outcomes.
type AdministerCheck struct {
	Principal model.Principal
	Target    model.Principal
	Current   model.ImCatalogSnapshot
}

// AccessChecker authenticates credentials and authorizes access. Credentials are never stored or logged.
type AccessChecker interface {
	// Authenticate returns the principal a fresh credential proves. It establishes identity only; the Check methods
	// decide what that principal may do.
	Authenticate(ctx context.Context, credential auth.Credential) (model.Principal, error)
	// CheckRead authorizes source-only reads by current grants.
	CheckRead(context.Context, ReadCheck) error
	// CheckExecute authorizes a frozen command by current grants.
	CheckExecute(context.Context, ExecuteCheck) error
	// CheckAdminister authorizes cross-principal outcome lookup.
	CheckAdminister(context.Context, AdministerCheck) error
}

// PublisherStage is when a publisher check runs.
type PublisherStage uint8

const (
	// StageUnknown is the invalid zero PublisherStage.
	StageUnknown PublisherStage = iota
	// StageAdmission checks a writer before its attempt is admitted.
	StageAdmission
	// StagePublication checks a prepared candidate under the current-pointer lease.
	StagePublication
	// StageActivation checks a new generation after its publication, before quorum activation.
	StageActivation
)

// PublisherCheck asks whether this process may publish a candidate for a command. The checker distinguishes data
// publication by the effective write set's common owner, grant and control publication, and authorized-quorum
// recovery; an empty write set never authorizes control publication by itself. At StageAdmission no candidate exists
// yet: Candidate is zero and Base and Current are the same view.
type PublisherCheck struct {
	Stage       PublisherStage
	Command     model.FrozenCommand
	Base        View
	Current     View
	Candidate   CatalogState
	Plan        ExecutionPlan
	Incarnation string
}

// PublisherChecker authorizes this process as a command's publisher.
type PublisherChecker interface {
	CheckPublisher(context.Context, PublisherCheck) error
}

// ObjectRole classifies an object in a snapshot's data closure.
type ObjectRole uint8

const (
	// RoleUnknown is the invalid zero ObjectRole.
	RoleUnknown ObjectRole = iota
	RoleData
	RoleIcebergMetadata
	RoleIcebergManifest
	RoleIcebergManifestList
	RoleIndexManifest
	RoleIndexRun
)

// ClosureObject is one object of a data closure with its exact location, SHA-256 and length.
type ClosureObject struct {
	Ref  model.ObjectRef
	Role ObjectRole
}

// ClosureArgs names a catalog-verified snapshot and the tables whose data closure is required.
type ClosureArgs struct {
	Snapshot model.ImCatalogSnapshot
	// Tables are table UUIDs of Snapshot; every one must be resolved.
	Tables immutable.Slice[model.TableID]
}

// ClosureResolver returns the complete transitive data closure of tables in a snapshot: Iceberg metadata, manifest
// lists, manifests, data files and referenced index manifests and runs. An object inventory is not reachability; the
// resolver traverses references and fails rather than returning a partial closure.
type ClosureResolver interface {
	Resolve(context.Context, ClosureArgs) (immutable.Slice[ClosureObject], error)
}
