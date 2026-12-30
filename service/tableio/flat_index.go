package tableio

import (
	"crypto/sha256"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// FlatIndex holds the complete flat rows and one stored baseline from an exact, protected catalog selection.
// The manifest and optional run are caller-owned bytes; their identities do not establish row coverage.
type FlatIndex struct {
	// Table contains the authenticated catalog definitions and decoded native schema.
	Table model.ImTable
	// Rows contains the bounded native scan, independent of the index.
	Rows FlatTable
	// Index is the selected persisted descriptor, not a caller-supplied manifest name.
	Index model.IndexRef
	// Manifest and Run are verified against their references. Run is populated only for a single-run manifest.
	Manifest, Run []byte
	// Runs contains the verified files in manifest order for a multi-run selection only.
	Runs [][]byte
}

// ReadFlatIndex reads a whole flat table in the read schema profile and one zero- or single-run index under
// one fresh cursor. The constraint selector must be a canonical nonzero UUID before any catalog access.
// Record must be exact and runBytes must be positive. It takes only the name, UUID and head
// from the supplied Table and reselects its constraints and descriptors from the admitted catalog record. A
// nonzero metadata size must match the verified native bytes, not the unenriched persisted reference.
// Each file gets a fresh role-specific borrow; native and index
// source bytes together must fit 4 MiB. A run larger than runBytes is refused before its role-specific cache
// read; neither bound limits closure discovery. No result survives a read or cleanup failure. This does not open the
// SSTable, prove index coverage, or authorize later delivery or use of a negative lookup.
func (m *Manager) ReadFlatIndex(ctx context.Context, store *catalog.Store, r MetadataRead, id string, runBytes int64) (FlatIndex, error) {
	return m.ReadIndexRows(ctx, store, IndexRowsRead{Read: r, Constraint: id, Rows: flatRowLimit, RunBytes: runBytes})
}

// IndexRowsRead selects a complete protected native scan and its stored index under independent ceilings.
type IndexRowsRead struct {
	// Read identifies the exact protected table selection and deadline.
	Read MetadataRead
	// Constraint is the canonical nonzero UUID of the selected key.
	Constraint string
	// Rows caps the native rows across all live data files. The flat scanner's own ceiling also applies.
	Rows int
	// RunBytes caps the total stored run bytes.
	RunBytes int64
	// FileBytes caps each stored run independently. Zero uses RunBytes alone.
	FileBytes int64
	// MaxRuns caps the number of stored runs. Zero retains the single-run profile.
	MaxRuns int
}

// validate refuses incomplete selections or nonpositive limits before catalog access.
func (a IndexRowsRead) validate() error {
	if a.Read.Record.Location() == "" || a.Read.Deadline.IsZero() || a.Rows <= 0 || a.RunBytes <= 0 || a.MaxRuns < 0 || a.FileBytes < 0 {
		return errors.New("stored index read requires an exact record, deadline, positive row and byte limits, and nonnegative file and count limits")
	}
	if a.Read.Table.GetMetadata().Size < 0 {
		return errors.New("stored index read requires a nonnegative metadata length")
	}
	if parsed, err := uuid.Parse(a.Constraint); err != nil || parsed == uuid.Nil() || parsed.String() != a.Constraint {
		return errors.New("stored index read requires a canonical nonzero constraint UUID")
	}
	return nil
}

// ReadIndexRows reads the same complete image as [Manager.ReadFlatIndex], with an additional positive row
// ceiling checked against the manifest inventory before requesting Parquet data through the cache. An explicit
// MaxRuns permits multiple files. All run locations and lengths must fit before the first role-specific run read.
// A negative expected metadata length is refused before registration. It never returns a partial scan. These
// ceilings do not bound registration, closure discovery or manifest decoding.
func (m *Manager) ReadIndexRows(ctx context.Context, store *catalog.Store, a IndexRowsRead) (FlatIndex, error) {
	r, id, runBytes := a.Read, a.Constraint, a.RunBytes
	if m == nil || m.args.Cache == nil {
		return FlatIndex{}, errors.ErrInvalidArgument(ctx, errors.New("stored index read requires a configured cache"))
	}
	if err := a.validate(); err != nil {
		return FlatIndex{}, errors.ErrInvalidArgument(ctx, err)
	}
	ctx, cancel := context.WithDeadline(ctx, r.Deadline)
	defer cancel()
	return protectedTable(ctx, store, r, 64, func(root *catalog.ReadRoot) (FlatIndex, error) {
		var zero FlatIndex
		view, record, err := store.AtRecord(ctx, r.Snapshot)
		if err != nil {
			return zero, err
		}
		t, ok := view.GetTables().Get(r.Table.GetName())
		want := r.Table.GetMetadata()
		if !ok || record != r.Record || t.GetID() != r.Table.GetID() ||
			t.GetMetadata().Location != want.Location || t.GetMetadata().Digest != want.Digest {
			return zero, errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("index selection differs from protected record"))
		}
		var idx model.IndexRef
		for _, ref := range t.GetIndexes().All() {
			if ref.ConstraintID == id {
				idx = ref
				break
			}
		}
		scope, ok := root.Scope()
		if !ok || !scope.MatchesTableObject(idx.Manifest.Location, t.GetName(), catalog.RoleIndexManifest, id) {
			return zero, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("no bound index manifest for selected key"))
		}
		read := m.flatSource(root, r.Credential)
		budget := flatReadBudget{source: flatLimit, output: flatLimit}
		rows, err := scanFlatRows(ctx, flatSelection{id: t.GetID(), root: t.GetMetadata(), read: read, profile: scanFields}, nil, &budget, a.Rows)
		if err != nil {
			return zero, err
		}
		if err := rows.Layout.CheckMetadataSize(ctx, want.Size); err != nil {
			return zero, err
		}
		t = t.SetSchema(rows.Schema)
		if budget.source <= 0 {
			return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("no source budget for stored index"))
		}
		data, err := read(ctx, idx.Manifest.Location, catalog.RoleIndexManifest, budget.source)
		if err != nil {
			return zero, err
		}
		refs, err := catalog.DecodeIndexRuns(ctx, data, t, idx, rows.Layout.DataSnapshot())
		if err != nil {
			return zero, err
		}
		image := FlatIndex{Table: t, Rows: rows, Index: idx, Manifest: data}
		if len(refs) > max(1, a.MaxRuns) {
			return zero, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("index exceeds supported count run limit"))
		}
		remaining := budget.source - int64(len(data))
		for _, ref := range refs {
			if !scope.MatchesTableObject(ref.Location, t.GetName(), catalog.RoleIndexRun, id) {
				return zero, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("count run outside managed scope"))
			}
			if ref.Size > runBytes || a.FileBytes != 0 && ref.Size > a.FileBytes {
				return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
					errors.Join(errors.New("stored count run exceeds run byte limit"), errors.ErrPermanent))
			}
			if remaining <= 0 || ref.Size > remaining {
				return zero, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("count run exceeds remaining source budget"))
			}
			runBytes -= ref.Size
			remaining -= ref.Size
		}
		for _, ref := range refs {
			run, err := read(ctx, ref.Location, catalog.RoleIndexRun, ref.Size)
			if err != nil {
				return zero, err
			}
			if int64(len(run)) != ref.Size || sha256.Sum256(run) != ref.Digest {
				return zero, errors.E(ctx, errors.CatStorage, errors.TypeIndexUnavailable, errors.New("stored count run differs from manifest"))
			}
			if len(refs) == 1 {
				image.Run = run
			} else {
				image.Runs = append(image.Runs, run)
			}
		}
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		return image, nil
	})
}
