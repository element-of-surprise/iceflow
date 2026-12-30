package index

import (
	"crypto/sha256"
	"encoding/hex"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// runTarget is the attempt and constraint-scoped file name for one local run.
type runTarget struct {
	attempt catalog.IcebergAttempt
	file    catalog.IndexFile
}

// describe writes one attempt-scoped local run and returns its manifest entry, not a complete manifest.
// The length and hash cover exactly the finished bytes, not unused room in dst. Bounds and entry count
// describe the read-back sequence including tombstones. No storage is consulted or modified; a failure
// returns no descriptor and a successful descriptor alone establishes neither row coverage nor durability.
func (r runTarget) describe(ctx context.Context, dst []byte, entries []keyCount) (*storage.IndexRun, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if r.file.Role != catalog.RoleIndexRun {
		return nil, errors.ErrInvalidArgument(ctx, errors.New("run descriptor needs an index run location"))
	}
	loc, err := r.attempt.IndexOutput(ctx, r.file)
	if err != nil {
		return nil, err
	}
	n, err := writeCountRun(ctx, dst, entries)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(dst[:n])
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return &storage.IndexRun{Location: loc, Sha256: hex.EncodeToString(sum[:]), ByteLength: uint64(n), Entries: uint64(len(entries)),
		MinimumKey: []byte(entries[0].key), MaximumKey: []byte(entries[len(entries)-1].key)}, nil
}
