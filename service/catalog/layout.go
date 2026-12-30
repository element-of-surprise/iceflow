package catalog

import (
	"crypto/sha256"
	"encoding/hex"
	"regexp"
	"strconv"
	"strings"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
)

var accountName = regexp.MustCompile(`^[a-z0-9]{3,24}$`)

// Validate checks the storage account, container and exact prefix syntax without contacting Azure.
func (s Scope) Validate() error {
	if !accountName.MatchString(s.Account) {
		return errors.New("Scope.Account is not a storage account name")
	}
	if err := blobname.Container(s.Container); err != nil {
		return errors.New("Scope.Container " + err.Error())
	}
	if err := blobname.Prefix(s.Prefix); err != nil {
		return errors.New("Scope.Prefix " + err.Error())
	}
	return nil
}

// Fixed layout-relative names of the catalog's control objects.
const (
	currentName     = "catalog/current.pb"
	lifetimesName   = "control/lifetimes.pb"
	publicationName = "control/publication"
	gcLeaseName     = "maintenance/gc-lease"
)

// layout maps layout-relative names to full blob names and canonical az:// locations within the catalog scope.
type layout struct {
	scope Scope
	// base is the configured prefix with its boundary slash, or empty for the whole container.
	base string
}

func newLayout(s Scope) layout {
	l := layout{scope: s}
	if s.Prefix != "" {
		l.base = s.Prefix + "/"
	}
	return l
}

// name returns the full blob name of a layout-relative name.
func (l layout) name(rel string) string { return l.base + rel }

// location returns the canonical az:// location of a layout-relative name.
func (l layout) location(rel string) string {
	return "az://" + l.scope.Container + "/" + blobname.Escape(l.base+rel)
}

// relative returns the layout-relative name of a canonical az:// location strictly beneath the catalog prefix that
// the Blob adapter can address exactly, or false.
func (l layout) relative(location string) (string, bool) {
	if !strings.HasPrefix(location, "az://") {
		return "", false
	}
	return l.target(location)
}

// target validates an exact object name supplied in either input form before returning its layout-relative part.
// Relative names are not percent-decoded. List prefixes may be partial and use separate checks.
func (l layout) target(location string) (string, bool) {
	name, err := blobname.DecodeName(l.scope.Container, l.base, location)
	if err != nil || blobname.Name(name) != nil {
		return "", false
	}
	rel, ok := strings.CutPrefix(name, l.base)
	if !ok || rel == "" || rel[0] == '/' {
		return "", false
	}
	return rel, true
}

// MatchesTableObject reports whether loc is a canonical managed output for table and role in this [Scope].
// Index roles require their exact constraint ID; other roles require an empty constraint. Any canonical attempt
// is eligible because a snapshot can retain older files. This checks naming, not identity, access or reachability.
func (s Scope) MatchesTableObject(loc string, table model.TableName, role ObjectRole, constraint string) bool {
	if s.Validate() != nil {
		return false
	}
	rel, ok := newLayout(s).relative(loc)
	if !ok {
		return false
	}
	var parts managedName
	actual, managed := parts.parse(rel)
	if !managed || actual != uploadRoles[role] {
		return false
	}
	if parts[1] != table.Namespace() || parts[2] != table.Name() {
		return false
	}
	if role == RoleIndexManifest || role == RoleIndexRun {
		return parts[7] == constraint
	}
	return constraint == ""
}

// DataOutput returns the canonical Parquet location for one table, transaction attempt and nonzero file UUID.
// The caller chooses the ID; this does not reserve a name, prove uniqueness, enroll an upload or grant access.
// The full blob name must fit Azure's name and segment bounds after adding the configured prefix.
func (s Scope) DataOutput(ctx context.Context, table model.TableName, key model.AttemptKey, id uuid.UUID) (string, error) {
	return s.IcebergOutput(ctx, table, key, id, RoleData)
}

// IcebergOutput constructs one attempt's canonical data, metadata, manifest or manifest-list location. Other
// roles are refused. As with [Scope.DataOutput], the caller supplies the ID; this allocates no object or authority.
func (s Scope) IcebergOutput(ctx context.Context, table model.TableName, key model.AttemptKey, id uuid.UUID, role ObjectRole) (string, error) {
	a, err := s.IcebergAttempt(ctx, key)
	if err != nil {
		return "", err
	}
	return a.Output(ctx, table, id, role)
}

// Output names a native file in this exact attempt. It refuses a zero attempt and unsupported roles;
// as with [Scope.IcebergOutput], success neither reserves the caller's file ID nor permits a write. Both table
// components must be addressable before either is copied into the attempt directory.
func (a IcebergAttempt) Output(ctx context.Context, table model.TableName, id uuid.UUID, role ObjectRole) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if a.key.Attempt() == 0 || !outputTable(table) || id == uuid.Nil() {
		return "", errors.ErrInvalidArgument(ctx, errors.New("invalid Iceberg output table, attempt or file ID"))
	}
	l := a.layout
	rel := tableAttemptDir(table, a.key.Transaction(), a.key.Attempt())
	switch role {
	case RoleData:
		rel += "data/" + id.String() + ".parquet"
	case RoleIcebergMetadata:
		rel += "metadata/" + id.String() + ".metadata.json"
	case RoleIcebergManifest:
		rel += "metadata/" + id.String() + ".avro"
	case RoleIcebergManifestList:
		rel += "metadata/snap-" + id.String() + ".avro"
	default:
		return "", errors.ErrInvalidArgument(ctx, errors.New("not an Iceberg table output role"))
	}
	if err := blobname.Name(l.name(rel)); err != nil {
		return "", errors.ErrInvalidArgument(ctx, err)
	}
	return l.location(rel), nil
}

// IndexFile names one index manifest or run to be built. Naming it is not evidence that the file or constraint exists.
type IndexFile struct {
	// Table is the exact table name at this attempt's base.
	Table model.TableName
	// Constraint is the canonical nonzero ID, not the constraint's display name.
	Constraint string
	// ID is a nonzero file UUID supplied by the caller.
	ID uuid.UUID
	// Role is RoleIndexManifest or RoleIndexRun.
	Role ObjectRole
}

// IndexOutput returns the canonical location for one index file in this attempt. It does not reserve the ID,
// load a constraint, register an upload or grant authority. It checks both table components before constructing
// the attempt directory. [IcebergAttempt.Matches] remains Iceberg-file-only.
func (a IcebergAttempt) IndexOutput(ctx context.Context, f IndexFile) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if a.key.Attempt() == 0 || !outputTable(f.Table) || !canonicalUUID(f.Constraint) || f.ID == uuid.Nil() {
		return "", errors.ErrInvalidArgument(ctx, errors.New("invalid index output table, attempt, constraint or file ID"))
	}
	ext := ".sst"
	switch f.Role {
	case RoleIndexRun:
	case RoleIndexManifest:
		ext = ".pb"
	default:
		return "", errors.ErrInvalidArgument(ctx, errors.New("not an index output role"))
	}
	rel := tableAttemptDir(f.Table, a.key.Transaction(), a.key.Attempt()) + "indexes/" + f.Constraint + "/" + f.ID.String() + ext
	if err := blobname.Name(a.layout.name(rel)); err != nil {
		return "", errors.ErrInvalidArgument(ctx, err)
	}
	return a.layout.location(rel), nil
}

func snapshotName(id model.SnapshotID) string { return "catalog/snapshots/" + id.String() + ".pb" }

func transactionDir(tx model.TransactionID) string { return "transactions/" + string(tx) + "/" }

func identityName(tx model.TransactionID) string { return transactionDir(tx) + "identity.pb" }

func statusName(tx model.TransactionID) string { return transactionDir(tx) + "status.pb" }

// attemptDir is the layout-relative attempt-control prefix, with its final slash.
func attemptDir(tx model.TransactionID, attempt model.AttemptID) string {
	return transactionDir(tx) + "attempts/" + strconv.FormatUint(uint64(attempt), 10) + "/"
}

func intentName(tx model.TransactionID, attempt model.AttemptID) string {
	return attemptDir(tx, attempt) + "intent.pb"
}

func proposalName(tx model.TransactionID, attempt model.AttemptID) string {
	return attemptDir(tx, attempt) + "proposal.pb"
}

func resultName(tx model.TransactionID, attempt model.AttemptID) string {
	return attemptDir(tx, attempt) + "result.pb"
}

func inventoryName(tx model.TransactionID, attempt model.AttemptID) string {
	return attemptDir(tx, attempt) + "objects.pb"
}

func validationName(tx model.TransactionID, attempt model.AttemptID) string {
	return attemptDir(tx, attempt) + "validation.pb"
}

// uploadName is the upload intent of the object at a canonical location: its file name is H(UTF8(location)).
func uploadName(tx model.TransactionID, attempt model.AttemptID, location string) string {
	sum := sha256.Sum256([]byte(location))
	return attemptDir(tx, attempt) + "uploads/" + hex.EncodeToString(sum[:]) + ".pb"
}

// tableAttemptDir is the layout-relative output prefix of one table for one attempt, with its final slash.
func tableAttemptDir(table model.TableName, tx model.TransactionID, attempt model.AttemptID) string {
	return tableAttemptsDir(table) + string(tx) + "/" + strconv.FormatUint(uint64(attempt), 10) + "/"
}

// outputTable checks both table-name components as literal Blob segments before constructing a path from them.
// The complete scoped name must still fit Azure's limits.
func outputTable(table model.TableName) bool {
	return blobname.IsSegment(table.Namespace()) && blobname.IsSegment(table.Name())
}

// tableAttemptsDir returns the boundary-terminated namespace of attempts for one already validated table name.
func tableAttemptsDir(table model.TableName) string {
	return "tables/" + table.Namespace() + "/" + table.Name() + "/attempts/"
}

func rootsName(digest string) string { return "control/roots/" + digest + ".pb" }

func genesisAuthorizationName(id string) string { return "control/genesis/" + id + ".pb" }

func recoveryAuthorizationName(id string) string { return "control/recovery/" + id + ".pb" }

func genesisReceiptName(digest string) string { return "control/genesis/receipts/" + digest + ".pb" }

func generationName(generation model.GenerationID, digest string) string {
	return "control/generations/" + generation.String() + "/" + digest + ".pb"
}

func sweepName(id string) string { return "maintenance/sweeps/" + id + ".pb" }

func candidatesName(digest string) string { return "maintenance/candidates/" + digest + ".pb" }
