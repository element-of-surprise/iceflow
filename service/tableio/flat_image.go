package tableio

import (
	"crypto/sha256"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// FlatImageObject is one caller-owned exact native file for an in-memory [ReadFlatImage]. Its reference must
// include the observed byte count, not the zero used for an unknown catalog length.
type FlatImageObject struct {
	// Object declares the file's literal location, digest, length and role.
	Object catalog.ClosureObject
	// Bytes holds its complete native encoding and must not change during the read.
	Bytes []byte
}

// FlatImageArgs describes an already-materialized flat image; none of its names are opened.
type FlatImageArgs struct {
	// Scope defines the syntax of managed table object names, not an account credential.
	Scope catalog.Scope
	// Table supplies the expected table UUID, name and exact metadata reference, including its byte count.
	Table model.ImTable
	// Objects holds exactly the metadata, current list and manifests, and live Parquet files read by the
	// flat profile. It is not the larger closure a catalog registers to protect history.
	Objects []FlatImageObject
}

// ReadFlatImage decodes a bounded, trusted writer's in-memory candidate using the same flat reader as
// [Manager.ReadRewriteTable]. It checks exact bytes and managed table/role names, rejects duplicate, missing and
// unused objects, and enforces 64 objects and 4 MiB of source bytes before decoding. No caller buffer is retained;
// callers must not mutate args or its bytes until return. It does not open files, follow network locations, read
// credentials or establish that a Blob exists. Agreement with caller-supplied references proves neither authority
// nor correct mutation semantics, deletion protection, retained history or publication. In particular it reads
// live rows, not whether tombstones cover a parent or whether an overwrite preserved original sequences.
// Do not use it to serve a catalog read; that requires an authenticated read root.
func ReadFlatImage(ctx context.Context, args FlatImageArgs) (FlatTable, error) {
	return ReadFlatImageRows(ctx, args, flatRowLimit)
}

// ReadFlatImageRows checks the same caller-owned image as [ReadFlatImage], with an additional positive
// row ceiling. It checks all supplied object digests before planning, but decodes no Parquet when the live
// manifest inventory already exceeds the ceiling. Success still requires the complete image and actual counts.
func ReadFlatImageRows(ctx context.Context, args FlatImageArgs, rows int) (FlatTable, error) {
	return readImageRows(ctx, args, rewriteFields, nil, rows)
}

// ReadProjectionImage applies the object checks, bounds and input lifetime of [ReadFlatImage] to a read-only
// projection, using the scalar types of [Manager.ReadFlatTable]. It does not establish rewrite compatibility,
// check the provenance of the caller's bytes, or authorize access or publication.
func ReadProjectionImage(ctx context.Context, args FlatImageArgs) (FlatTable, error) {
	return ReadProjectionImageRows(ctx, args, flatRowLimit)
}

// ReadProjectionImageRows checks the same image as [ReadProjectionImage], with a positive row ceiling checked
// against the live manifest inventory before decoding Parquet. Success does not establish rewrite compatibility.
func ReadProjectionImageRows(ctx context.Context, args FlatImageArgs, rows int) (FlatTable, error) {
	return readImageRows(ctx, args, scanFields, nil, rows)
}

// readFlatImage checks the selected field profile and optionally records the overwrite graph during the manifest walk.
func readFlatImage(ctx context.Context, args FlatImageArgs, profile fieldProfile, trace *overwriteGraph) (FlatTable, error) {
	return readImageRows(ctx, args, profile, trace, flatRowLimit)
}

// readImageRows verifies the complete borrowed inventory before bounded row decoding in the selected profile.
func readImageRows(ctx context.Context, args FlatImageArgs, profile fieldProfile, trace *overwriteGraph, rows int) (FlatTable, error) {
	var zero FlatTable
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if rows <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("flat image requires a positive row ceiling"))
	}
	if err := args.Scope.Validate(); err != nil {
		return zero, errors.ErrInvalidArgument(ctx, err)
	}
	if len(args.Objects) > 64 {
		return zero, flatBound(ctx)
	}
	root := args.Table.GetMetadata()
	if root.Size <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("flat image requires an exact metadata byte count"))
	}
	files := make(map[string]FlatImageObject, len(args.Objects))
	remaining := int64(flatLimit)
	for _, file := range args.Objects {
		if err := ctx.Err(); err != nil {
			return zero, err
		}
		ref, role := file.Object.Ref, file.Object.Role
		if _, exists := files[ref.Location]; exists || !args.Scope.MatchesTableObject(ref.Location, args.Table.GetName(), role, "") ||
			ref.Size <= 0 || ref.Size != int64(len(file.Bytes)) {
			return zero, errors.ErrInvalidArgument(ctx, errors.New("invalid or duplicate flat image object"))
		}
		if ref.Size > remaining {
			return zero, flatBound(ctx)
		}
		if sha256.Sum256(file.Bytes) != ref.Digest {
			return zero, manifestCorrupt(ctx, errors.New("flat image object differs from declared digest"))
		}
		files[ref.Location] = file
		remaining -= ref.Size
	}
	get := func(ctx context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
		f, ok := files[loc]
		if !ok || f.Object.Role != role {
			return nil, errors.ErrInvalidArgument(ctx, errors.New("missing or role-mismatched flat image object"))
		}
		if f.Object.Ref.Size > limit {
			return nil, flatBound(ctx)
		}
		delete(files, loc)
		return f.Bytes, nil
	}
	budget := flatReadBudget{source: flatLimit, output: flatLimit}
	out, err := scanFlatRows(ctx, flatSelection{id: args.Table.GetID(), root: root, read: get, profile: profile}, trace, &budget, rows)
	if err != nil {
		return zero, err
	}
	if len(files) != 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("flat image contains unreachable objects"))
	}
	return out, nil
}
