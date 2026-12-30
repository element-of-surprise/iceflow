package catalog

import (
	"crypto/sha256"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/sizes"
)

// IcebergReadbackArgs selects one caller-owned flat output for an exact byte comparison against a Blob GET.
type IcebergReadbackArgs struct {
	// Get must be a fresh, authorized read from the attempt's configured storage account, not a cache.
	Get func(context.Context, string) (blob.Object, error)
	// Table identifies the expected table in the attempt namespace.
	Table model.TableName
	// Object describes the exact native file's managed name, role, size and digest.
	Object ClosureObject
	// Bytes is the original local payload. The caller must not modify it until return.
	Bytes []byte
}

// CheckOutput compares one 1-byte to 4-MiB flat output against its descriptor before calling Get once. Success
// requires a strong version tag, the exact response reference, the expected bytes and SHA-256, exact EOF and a
// successful body close with the context still live. Every returned non-nil body is closed even on error.
// Cancellation observed upon return from the read is reported alongside any independent failure. The caller supplies authority and
// protection: this observation does not record an intent, prove who uploaded the bytes, their continued existence,
// inventory completeness or permission to write. It never writes, retries or reconciles a transaction.
func (a IcebergAttempt) CheckOutput(ctx context.Context, args IcebergReadbackArgs) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if args.Get == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing Iceberg output reader"))
	}
	if err := a.CheckFile(ctx, IcebergOutputFile{Table: args.Table, Object: args.Object, Bytes: args.Bytes}); err != nil {
		return err
	}
	return a.readCheckedOutput(ctx, args)
}

// CheckFile verifies a local flat file's table, role and canonical attempt location, bounded size and digest.
// The caller must not modify the bytes during the call. Success neither records an intent nor reads storage.
func (a IcebergAttempt) CheckFile(ctx context.Context, file IcebergOutputFile) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !a.Matches(file.Object.Ref.Location, file.Table, file.Object.Role) {
		return errors.ErrInvalidArgument(ctx, errors.New("output outside the expected Iceberg attempt, table or role"))
	}
	return checkFlatBytes(ctx, file.Object.Ref, file.Bytes)
}

// checkFlatBytes verifies the size and digest of a borrowed, bounded local payload without I/O.
func checkFlatBytes(ctx context.Context, ref model.ObjectRef, data []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if len(data) > 4*sizes.MiB {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("flat output exceeds the readback byte limit"), errors.ErrPermanent))
	}
	if len(data) == 0 || ref.Size != int64(len(data)) || sha256.Sum256(data) != ref.Digest {
		return errors.ErrInvalidArgument(ctx, errors.New("local flat payload differs from its descriptor"))
	}
	return nil
}

// readCheckedOutput compares one fresh Blob response to the local bytes. The caller must have checked the
// reader, namespace and descriptor and must keep the bytes unchanged until return.
func (a IcebergAttempt) readCheckedOutput(ctx context.Context, args IcebergReadbackArgs) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	ref := args.Object.Ref
	reader := chainVerifier{layout: a.layout, getBlob: args.Get}
	rel, _ := a.layout.relative(ref.Location) // Matches already checked the canonical location.
	_, err := reader.getBody(ctx, rel, func(obj blob.Object, loc string) ([]byte, error) {
		if !obj.ETag.Valid() || obj.Ref != ref {
			return nil, corrupt(ctx, "flat output read at %s lacks the expected version metadata", loc)
		}
		equal, err := compareBody(ctx, obj, loc, ref.Size, args.Bytes)
		if err != nil {
			return nil, err
		}
		if !equal {
			return nil, corrupt(ctx, "flat output at %s differs from its expected bytes", loc)
		}
		return nil, nil
	})
	if ended := ctx.Err(); ended != nil {
		if err != nil {
			return errors.Join(ended, err)
		}
		return ended
	}
	return err
}
