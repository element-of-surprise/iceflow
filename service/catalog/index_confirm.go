package catalog

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// IndexPayload describes original local bytes for a single proposed index output.
type IndexPayload struct {
	// File supplies the table, stored constraint ID, role and original file UUID.
	File IndexFile
	// Ref supplies the canonical location, exact byte length and digest of Bytes.
	Ref model.ObjectRef
	// Bytes is borrowed for this call and must remain unchanged.
	Bytes []byte
}

// IndexConfirmArgs describes the outputs of a one-constraint baseline build.
type IndexConfirmArgs struct {
	// Registration names the writer's recorded execution on this Store.
	Registration model.Registration
	// Files is one manifest and at most one run of the same table and constraint, strictly sorted by location.
	Files []IndexPayload
	// Limit is the positive byte limit for the encoded inventory, at most the catalog record ceiling.
	Limit int
}

// ConfirmIndexInventory compares a baseline's local files with the writer's recorded upload intents and fresh
// Blob reads, returning an attempt-scoped inventory reference and caller-owned bytes, or neither on failure.
// Each payload must be positive and at most 4 MiB. It neither parses the formats nor verifies that the manifest
// references the supplied run, that all intended outputs were listed, or that the index covers a table. It
// performs no writes, and grants no authorization, continued protection, lookup authority or permission to publish.
func (s *Store) ConfirmIndexInventory(ctx context.Context, args IndexConfirmArgs) (model.ObjectRef, []byte, error) {
	return s.confirmIndexFiles(ctx, args.Registration, IndexedFiles{Index: args.Files, Limit: args.Limit}, indexOnly)
}

// ConfirmIndexedRewrite checks the listed native outputs and one baseline's outputs as a single inventory for one
// table and registered attempt. Native must be nonempty and strictly location-sorted, independently of args.Files.
// The caller retains all inputs and must keep them unchanged until return. All declarations are checked before any
// payload read; the result is in global location order and args.Limit bounds the combined inventory. Like
// [Store.ConfirmIndexInventory], it proves neither completeness nor semantic agreement between the index and rows.
func (s *Store) ConfirmIndexedRewrite(ctx context.Context, args IndexConfirmArgs, native []IcebergOutputFile) (model.ObjectRef, []byte, error) {
	return s.confirmIndexFiles(ctx, args.Registration, IndexedFiles{args.Files, native, args.Limit}, singleRewrite)
}

// ConfirmRebuiltFiles confirms native outputs and up to 64 same-table baselines in one attempt inventory.
// Each baseline requires its own manifest and permits at most one run. All intents are checked before reading
// any payload. It checks bytes and names, not coverage or agreement with the native data, and performs no writes.
func (s *Store) ConfirmRebuiltFiles(ctx context.Context, reg model.Registration, files IndexedFiles) (model.ObjectRef, []byte, error) {
	return s.confirmIndexFiles(ctx, reg, files, setRewrite)
}

// indexProfile selects the allowed kinds and number of output groups before any durable read.
type indexProfile uint8

const (
	indexOnly indexProfile = iota
	singleRewrite
	setRewrite
)

// confirmIndexFiles merges the two location-ordered lists and checks every descriptor before any stored read.
func (s *Store) confirmIndexFiles(ctx context.Context, reg model.Registration, input IndexedFiles, p indexProfile) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	if err := s.begin(ctx); err != nil {
		return zero, nil, err
	}
	defer s.end()
	a, err := s.args.Scope.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return zero, nil, err
	}
	result, err := a.indexInventory(ctx, input, p)
	if err != nil {
		return zero, nil, err
	}
	if err := a.confirmStoredFiles(ctx, s, reg, result.Files, result.Ref, result.Bytes); err != nil {
		return zero, nil, err
	}
	return result.Ref, result.Bytes, nil
}

// IndexedFiles supplies two independent, strictly location-ordered lists for one table.
type IndexedFiles struct {
	// Index holds one manifest and at most one run per key, with original file identities and bytes.
	Index []IndexPayload
	// Native holds a nonempty list of native outputs from the same attempt and table.
	Native []IcebergOutputFile
	// Limit bounds the encoded inventory bytes.
	Limit int
}

// IndexedInventory contains a prospective objects.pb and the same files in declaration order. It proves no upload.
type IndexedInventory struct {
	// Ref names the attempt control and identifies its exact bytes.
	Ref model.ObjectRef
	// Bytes is caller-owned.
	Bytes []byte
	// Files is caller-owned; its payload buffers still alias the inputs.
	Files []IcebergOutputFile
}

// CheckIndexedFiles checks the original file identities, local bytes and combined limits without using storage.
// The caller must not mutate inputs during the call. Failure returns an empty inventory. Success does not verify
// the native graph or index coverage, establish any registration or authorize sending declarations.
func (a IcebergAttempt) CheckIndexedFiles(ctx context.Context, args IndexedFiles) (IndexedInventory, error) {
	return a.indexInventory(ctx, args, singleRewrite)
}

// CheckRebuiltFiles performs the local checks for [Store.ConfirmRebuiltFiles] and returns one globally sorted
// inventory. It borrows payloads, accepts no more than 64 constraint IDs, and makes no storage calls.
func (a IcebergAttempt) CheckRebuiltFiles(ctx context.Context, args IndexedFiles) (IndexedInventory, error) {
	return a.indexInventory(ctx, args, setRewrite)
}

// indexInventory checks and merges the supplied profile, allowing index-only callers to omit native files.
func (a IcebergAttempt) indexInventory(ctx context.Context, args IndexedFiles, p indexProfile) (IndexedInventory, error) {
	var zero IndexedInventory
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	n := args.Native
	keys := 1
	if p == setRewrite {
		keys = maxRebuiltIndexes
	}
	if len(args.Index) < 1 || len(args.Index) > 2*keys {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("index file count outside supported baseline bounds"))
	}
	mixed := p != indexOnly
	if mixed && len(n) == 0 || args.Limit <= 0 || args.Limit > maxRecordBytes {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid index inventory input or byte ceiling"))
	}
	if len(n) >= maxMessages-len(args.Index) || len(n) > args.Limit-len(args.Index) {
		return zero, exhausted(ctx, "combined index inventory exceeds record limits")
	}
	first := args.Index[0].File
	files := make([]IcebergOutputFile, 0, len(args.Index)+len(n))
	names := make(map[string]ObjectRole, len(args.Index))
	manifests, runs := map[string]bool{}, map[string]bool{}
	pos := 0
	for _, payload := range args.Index {
		f := payload.File
		loc, err := a.IndexOutput(ctx, f)
		if err != nil {
			return zero, err
		}
		seen := manifests
		if f.Role == RoleIndexRun {
			seen = runs
		}
		if loc != payload.Ref.Location || f.Table != first.Table || seen[f.Constraint] {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("misbound or repeated baseline file role"))
		}
		seen[f.Constraint], names[loc] = true, f.Role
		o := ClosureObject{Role: f.Role, Ref: payload.Ref}
		for pos < len(n) && n[pos].Object.Ref.Location < loc {
			files = append(files, n[pos])
			pos++
		}
		files = append(files, IcebergOutputFile{Table: f.Table, Object: o, Bytes: payload.Bytes})
	}
	if len(manifests) < 1 || len(manifests) > keys {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("unsupported number of baseline manifests"))
	}
	for id := range runs {
		if !manifests[id] {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("index run lacks its constraint manifest"))
		}
	}
	files = append(files, n[pos:]...)
	source := inventorySource[IcebergOutputFile]{files, IcebergOutputFile.descriptor}
	ref, raw, err := source.encode(ctx, a, args.Limit, func(file IcebergOutputFile) bool {
		if file.Table != first.Table {
			return false
		}
		o := file.Object
		if role, ok := names[o.Ref.Location]; ok {
			return o.Role == role
		}
		return mixed && a.Matches(o.Ref.Location, first.Table, o.Role)
	})
	if err != nil {
		return zero, err
	}
	for _, file := range files {
		if err := checkFlatBytes(ctx, file.Object.Ref, file.Bytes); err != nil {
			return zero, err
		}
	}
	if err := ctx.Err(); err != nil {
		return zero, contextError(ctx, err)
	}
	return IndexedInventory{ref, raw, files}, nil
}
