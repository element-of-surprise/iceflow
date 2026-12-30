package catalog

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// IcebergOutputFile supplies original local bytes to compare against one attempt-scoped native object.
type IcebergOutputFile struct {
	// Table is the expected logical table in the managed output name.
	Table model.TableName
	// Object is the original descriptor including the role, location, length and digest.
	Object ClosureObject
	// Bytes are borrowed only during confirmation and must remain unchanged.
	Bytes []byte
}

// descriptor returns the file's declared closure object without copying payload bytes.
func (f IcebergOutputFile) descriptor() ClosureObject { return f.Object }

// IcebergConfirmArgs describes a single native inventory observation.
type IcebergConfirmArgs struct {
	// Registration identifies the writer's recorded execution on this Store.
	Registration model.Registration
	// Files contains caller-owned local descriptors and bytes in strict location order.
	Files []IcebergOutputFile
	// Limit bounds encoded objects.pb bytes, not total payload bytes.
	Limit int
}

// ConfirmIcebergInventory encodes files in the supplied strict location order and checks all original local bytes
// before any storage I/O. It then checks the recorded execution and upload intents before fetching any payload. It uses this
// Store's configured Blob client for the exact byte checks, never a caller-supplied GET. The caller must protect
// the objects and not mutate inputs until return. The encoded-byte ceiling and count limits of [IcebergAttempt.Inventory]
// apply. A no-match reads the status and intent, but no payload. Failure returns neither reference nor bytes.
// Success observes only the listed files, sequentially; it does not persist the inventory, establish authority,
// recheck current grants, prove continued registration or show that no upload intents were omitted.
func (s *Store) ConfirmIcebergInventory(ctx context.Context, args IcebergConfirmArgs) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	if err := s.begin(ctx); err != nil {
		return zero, nil, err
	}
	defer s.end()
	reg, files, limit := args.Registration, args.Files, args.Limit
	attempt, err := s.args.Scope.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		return zero, nil, err
	}
	if limit <= 0 || limit > maxRecordBytes {
		return zero, nil, errors.ErrInvalidArgument(ctx, errors.New("invalid native inventory byte ceiling"))
	}
	if len(files) >= maxMessages || len(files) > limit {
		return zero, nil, exhausted(ctx, "native inventory exceeds record limits")
	}
	source := inventorySource[IcebergOutputFile]{files, IcebergOutputFile.descriptor}
	ref, raw, err := source.encode(ctx, attempt, limit, func(f IcebergOutputFile) bool {
		return attempt.Matches(f.Object.Ref.Location, f.Table, f.Object.Role)
	})
	if err != nil {
		return zero, nil, err
	}
	if err := attempt.confirmFiles(ctx, s, args, ref, raw); err != nil {
		return zero, nil, err
	}
	return ref, raw, nil
}

// confirmFiles checks local bytes, every durable declaration and then every stored body. Its caller holds
// the store gate and has checked the exact names, roles and inventory encoding for the selected profile.
func (a IcebergAttempt) confirmFiles(ctx context.Context, s *Store, args IcebergConfirmArgs, ref model.ObjectRef, raw []byte) error {
	reg, files := args.Registration, args.Files
	for _, file := range files {
		if err := checkFlatBytes(ctx, file.Object.Ref, file.Bytes); err != nil {
			return err
		}
	}
	return a.confirmStoredFiles(ctx, s, reg, files, ref, raw)
}

// confirmStoredFiles observes all declared intents before reading the locally checked files back from storage.
func (a IcebergAttempt) confirmStoredFiles(ctx context.Context, s *Store, reg model.Registration, files []IcebergOutputFile, ref model.ObjectRef, raw []byte) error {
	checked, err := s.checkUploadInventory(ctx, reg, raw)
	if err != nil {
		return err
	}
	if checked != ref {
		return errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("inventory control reference mismatch"))
	}
	for _, f := range files {
		if err := a.readCheckedOutput(ctx, IcebergReadbackArgs{Get: s.getBlob, Table: f.Table, Object: f.Object, Bytes: f.Bytes}); err != nil {
			return err
		}
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	return nil
}
