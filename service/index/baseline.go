package index

import (
	"crypto/sha256"
	"encoding/hex"
	"slices"
	"strings"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"google.golang.org/protobuf/proto"
)

// BaselineArgs supplies one trusted local native candidate and a proposed destination. The caller must not
// mutate the image during the call. Bounds refer to logical data, not peak memory or physical storage.
type BaselineArgs struct {
	// Image is reopened completely by [tableio.ReadProjectionImageRows]; its table supplies the trusted constraints.
	Image tableio.FlatImageArgs
	// Attempt selects only an output naming scope, not a registration.
	Attempt model.AttemptKey
	// Constraint is the stored ID on the selected table.
	Constraint string
	// ManifestID and RunID are caller-supplied nonzero file UUIDs.
	ManifestID, RunID uuid.UUID
	// Rows and Keys are positive bounds on input rows and distinct encoded keys.
	Rows, Keys int
	// KeyBytes and ManifestBytes bound one key and the serialized manifest, in bytes.
	KeyBytes, ManifestBytes int
	// RunBuffer is nonempty caller-owned scratch; it may be overwritten even on failure.
	RunBuffer []byte
}

// validate rejects incomplete input and checks attempt and file name syntax before opening native bytes.
func (a BaselineArgs) validate(ctx context.Context) (runTarget, string, error) {
	if a.Rows <= 0 || a.Keys <= 0 || a.KeyBytes <= 0 || a.ManifestBytes <= 0 || len(a.RunBuffer) == 0 {
		return runTarget{}, "", errors.ErrInvalidArgument(ctx, errors.New("baseline requires positive row, key, manifest and run bounds"))
	}
	space, err := a.Image.Scope.IcebergAttempt(ctx, a.Attempt)
	if err != nil {
		return runTarget{}, "", err
	}
	return a.target(ctx, space, a.Image.Table.GetName())
}

// target validates both output names under the same attempt, constraint and table before reading rows.
func (a BaselineArgs) target(ctx context.Context, space catalog.IcebergAttempt, table model.TableName) (runTarget, string, error) {
	f := catalog.IndexFile{Table: table, Constraint: a.Constraint, ID: a.ManifestID, Role: catalog.RoleIndexManifest}
	loc, err := space.IndexOutput(ctx, f)
	if err != nil {
		return runTarget{}, "", err
	}
	f.ID, f.Role = a.RunID, catalog.RoleIndexRun
	if _, err := space.IndexOutput(ctx, f); err != nil {
		return runTarget{}, "", err
	}
	return runTarget{space, f}, loc, nil
}

// Baseline is a local candidate only. No presence, authorization, upload, transaction validation or publication
// is implied. A caller that changes any returned bytes invalidates their reference.
type Baseline struct {
	// Index references the exact manifest bytes and carries the bound definition and codec.
	Index model.IndexRef
	// Manifest is owned by the caller independently of the supplied run buffer.
	Manifest []byte
	// Run references the only count run, or is zero when no non-null key occurs.
	Run model.ObjectRef
	// RunBytes aliases the used prefix of RunBuffer and is nil for a zero-run baseline.
	RunBytes []byte
	files    []catalog.IndexPayload
	key      *storage.KeySchema
	bounds   baselineBounds
	attempt  model.AttemptKey
}

// baselineBounds limits projection of both the original and the independently replayed flat scan.
type baselineBounds struct {
	countLimits
	keyBytes, runBytes int
}

// baselineTable binds the native schema without overwriting conflicting schema evidence on the supplied table.
func baselineTable(ctx context.Context, t model.ImTable, schema model.Schema) (model.ImTable, error) {
	if sc := t.GetSchema(); sc != (model.Schema{}) && !sc.Equal(schema) {
		return model.ImTable{}, errors.ErrInvalidArgument(ctx, errors.New("baseline image disagrees with supplied hydrated schema"))
	}
	return t.SetSchema(schema), nil
}

// project binds the constraint to the verified row schema and counts every row without cloning non-key row values.
func (l baselineBounds) project(ctx context.Context, t model.ImTable, f tableio.FlatTable, id string) (catalog.IndexKeyBinding, []keyCount, error) {
	var zero catalog.IndexKeyBinding
	b, err := catalog.DeriveIndexKey(ctx, t, id)
	if err != nil {
		return zero, nil, err
	}
	p, err := bindIndexKey(ctx, f.Schema, b.Schema, l.keyBytes)
	if err != nil {
		return zero, nil, err
	}
	counts, err := p.batchCounts(ctx, f.Batch, l.countLimits, l.runBytes)
	if err != nil {
		return zero, nil, err
	}
	return b, counts, nil
}

// Files returns the build's original descriptors in inventory order. The slice and descriptors are caller-owned;
// each payload aliases the original manifest or run bytes and must remain unchanged for confirmation.
func (b Baseline) Files() []catalog.IndexPayload { return slices.Clone(b.files) }

// Confirm checks this build's original files against one registered writer's stored declarations and payloads.
// It returns prospective objects.pb bytes, not a stored control or a proof of ongoing coverage. The caller must
// maintain its holds and preserve the original bytes. Public descriptor-field changes do not replace the build.
func (b *Baseline) Confirm(ctx context.Context, s *catalog.Store, reg model.Registration, limit int) (model.ObjectRef, []byte, error) {
	if err := ctx.Err(); err != nil {
		return model.ObjectRef{}, nil, err
	}
	if b == nil || len(b.files) == 0 || s == nil {
		return model.ObjectRef{}, nil, errors.ErrInvalidArgument(ctx, errors.New("baseline confirmation requires the original build and store"))
	}
	return s.ConfirmIndexInventory(ctx, catalog.IndexConfirmArgs{Registration: reg, Files: b.files, Limit: limit})
}

// BuildLocalBaseline derives a complete local index for one PK, UNIQUE or child-FK constraint by scanning
// every live row in a bounded flat native image. It uses the decoded schema and native snapshot, never a
// caller-supplied count or snapshot ID. It verifies the local file and checks the manifest against the catalog
// decoder. Success records multiplicities, not constraint satisfaction. Failure returns no partial candidate.
func BuildLocalBaseline(ctx context.Context, args BaselineArgs) (*Baseline, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	dest, loc, err := args.validate(ctx)
	if err != nil {
		return nil, err
	}
	flat, err := tableio.ReadProjectionImageRows(ctx, args.Image, args.Rows)
	if err != nil {
		return nil, err
	}
	return args.write(ctx, args.Image.Table, flat, dest, loc)
}

// write constructs and verifies one local baseline from a complete scan of the selected table.
// If the manifest without any run descriptors exceeds its bound, it does not touch the run buffer.
func (a BaselineArgs) write(ctx context.Context, t model.ImTable, flat tableio.FlatTable, dest runTarget, loc string) (*Baseline, error) {
	table, err := baselineTable(ctx, t, flat.Schema)
	if err != nil {
		return nil, err
	}
	bounds := baselineBounds{countLimits{a.Rows, a.Keys}, a.KeyBytes, len(a.RunBuffer)}
	b, counts, err := bounds.project(ctx, table, flat, a.Constraint)
	if err != nil {
		return nil, err
	}
	meta := table.GetMetadata()
	m := &storage.IndexManifestRecord{FormatVersion: 1, CodecVersion: keyCodecVersion, TableUuid: table.GetID().String(), ConstraintId: a.Constraint,
		Metadata: &storage.Ref{Location: meta.Location, Sha256: hex.EncodeToString(meta.Digest[:])}, DefinitionSha256: hex.EncodeToString(b.Definition[:]),
		KeySchema: b.Schema, KeySchemaSha256: hex.EncodeToString(b.SchemaDigest[:]), State: storage.IndexManifestState_INDEX_MANIFEST_STATE_COMPLETE}
	snap := flat.Layout.DataSnapshot()
	if snap.IsSet() {
		m.DataSnapshot = &storage.IndexManifestRecord_SnapshotId{SnapshotId: snap.V()}
	} else {
		m.DataSnapshot = &storage.IndexManifestRecord_Empty{Empty: &storage.EmptyDataSnapshot{}}
	}
	checkManifest := func() error {
		if proto.Size(m) > a.ManifestBytes {
			return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.Join(errors.New("index manifest exceeds byte bound"), errors.ErrPermanent))
		}
		return nil
	}
	if err := checkManifest(); err != nil {
		return nil, err
	}
	if len(counts) != 0 {
		run, err := dest.describe(ctx, a.RunBuffer, counts)
		if err != nil {
			return nil, err
		}
		m.Runs = []*storage.IndexRun{run}
		if err := checkManifest(); err != nil {
			return nil, err
		}
	}
	raw, err := proto.Marshal(m)
	if err != nil {
		return nil, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, err)
	}
	idx := model.IndexRef{ConstraintID: a.Constraint, Definition: b.Definition, CodecVersion: keyCodecVersion,
		Manifest: model.ObjectRef{Location: loc, Digest: sha256.Sum256(raw), Size: int64(len(raw))}}
	refs, err := catalog.DecodeIndexRuns(ctx, raw, table, idx, snap)
	if err != nil {
		return nil, err
	}
	manifest := dest.file
	manifest.Role, manifest.ID = catalog.RoleIndexManifest, a.ManifestID
	out := &Baseline{Index: idx, Manifest: raw, bounds: bounds, key: b.Schema, attempt: a.Attempt,
		files: []catalog.IndexPayload{{File: manifest, Ref: idx.Manifest, Bytes: raw}}}
	if len(refs) == 1 {
		out.Run = refs[0]
		out.RunBytes = a.RunBuffer[:out.Run.Size:out.Run.Size]
		out.files = append(out.files, catalog.IndexPayload{File: dest.file, Ref: out.Run, Bytes: out.RunBytes})
		slices.SortFunc(out.files, func(l, r catalog.IndexPayload) int { return strings.Compare(l.Ref.Location, r.Ref.Location) })
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return out, nil
}
