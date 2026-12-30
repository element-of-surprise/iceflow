package catalog

import (
	"crypto/sha256"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/blobname"
	"github.com/element-of-surprise/iceflow/service/model"
)

// Inventory encodes prospective data, metadata, manifest and manifest-list descriptors into the catalog's native
// objects.pb format. Objects must be strictly location-sorted, positive-sized and under this exact attempt.
// This profile cannot represent an attempt with index outputs, and empty files are not native flat graphs.
// Every digest, including all-zero, is copied literally; no value stands for an unknown digest.
// The caller owns the inputs and must not modify them during the call. A positive encoded-byte limit no greater
// than the record codec's 64 MiB ceiling is required; the record's message-count ceiling also applies. Success
// returns caller-owned bytes and their exact scoped control location, digest and length, even for an empty list.
// Failure returns a zero reference and no bytes. This does not certify complete table coverage, admit a table,
// record an intent, compare object payloads, upload anything or establish that any of the listed objects exist.
func (a IcebergAttempt) Inventory(ctx context.Context, objects []ClosureObject, limit int) (model.ObjectRef, []byte, error) {
	source := inventorySource[ClosureObject]{objects, func(o ClosureObject) ClosureObject { return o }}
	return source.encode(ctx, a, limit, func(o ClosureObject) bool {
		_, ok := a.tableOf(o.Ref.Location, o.Role)
		return ok
	})
}

// inventorySource borrows the ordered declarations and extracts one descriptor at a time without copying payloads.
type inventorySource[T any] struct {
	items  []T
	object func(T) ClosureObject
}

// encode borrows descriptors from the ordered inputs without constructing another descriptor list.
// The profile checks each original input's name, role and any declared table before encoding it.
func (s inventorySource[T]) encode(ctx context.Context, a IcebergAttempt, limit int, valid func(T) bool) (model.ObjectRef, []byte, error) {
	var zero model.ObjectRef
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	if a.key.Attempt() == 0 || limit <= 0 || limit > maxRecordBytes {
		return zero, nil, errors.ErrInvalidArgument(ctx, errors.New("invalid Iceberg attempt or inventory byte limit"))
	}
	path := inventoryName(a.key.Transaction(), a.key.Attempt())
	if err := blobname.Name(a.layout.name(path)); err != nil {
		return zero, nil, errors.ErrInvalidArgument(ctx, err)
	}
	if len(s.items) >= maxMessages {
		return zero, nil, exhausted(ctx, "Iceberg inventory exceeds the record message limit")
	}
	record := &storage.InventoryRecord{FormatVersion: recordFormat, TransactionId: string(a.key.Transaction()), AttemptId: uint64(a.key.Attempt())}
	room := limit - record.SizeVT()
	if room < 0 {
		return zero, nil, exhausted(ctx, "Iceberg inventory header exceeds byte limit")
	}
	var previous string
	for _, item := range s.items {
		if err := ctx.Err(); err != nil {
			return zero, nil, err
		}
		file := s.object(item)
		ref := file.Ref
		if len(ref.Location) > room {
			return zero, nil, exhausted(ctx, "Iceberg inventory exceeds byte limit")
		}
		if !valid(item) || ref.Size <= 0 || ref.Location <= previous {
			return zero, nil, errors.ErrInvalidArgument(ctx, errors.New("invalid Iceberg inventory name, role, size or order"))
		}
		o := &storage.Object{Location: ref.Location, Sha256: digestText(ref.Digest), ByteLength: uint64(ref.Size), Role: uploadRoles[file.Role]}
		field := storage.InventoryRecord{Objects: []*storage.Object{o}}
		room -= field.SizeVT()
		if room < 0 {
			return zero, nil, exhausted(ctx, "Iceberg inventory exceeds byte limit")
		}
		record.Objects = append(record.Objects, o)
		previous = ref.Location
	}
	data, err := encode(ctx, record)
	if err != nil {
		return zero, nil, err
	}
	if err := ctx.Err(); err != nil {
		return zero, nil, err
	}
	return model.ObjectRef{Location: a.layout.location(path), Size: int64(len(data)), Digest: sha256.Sum256(data)}, data, nil
}
