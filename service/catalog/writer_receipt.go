package catalog

import (
	"crypto/sha256"
	"math"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// terminalRootBytes substitutes one observed terminal leaf into the v1 completion sizing tree of a validated,
// bounded root. It does not allocate the hypothetical leaf or release another attempt's promises. This is only
// the cost of retaining this history with the existing nesting, not the size or capacity of a complete v2 root.
func terminalRootBytes(ctx context.Context, root *dispatch.ScopeCells, tx model.TransactionID, body, match uint32) (int64, error) {
	leaf, err := terminalReceiptBytes(ctx, body, match)
	if err != nil {
		return 0, err
	}
	if root == nil {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("terminal sizing requires a provider root"))
	}
	i, ok := allocationIndex(root, tx)
	if !ok || root.Allocations[i].FirstAttempt == nil || root.Allocations[i].FirstAttempt.Terminal != nil {
		return 0, unsupported(ctx, "terminal sizing requires an attempt with an unspent terminal allowance")
	}
	size := projectedRoot(root, attemptSizing{tx: tx, terminal: leaf})
	if size > math.MaxInt32 {
		return 0, unsupported(ctx, "enclosing terminal history exceeds the protobuf message size limit")
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return size, nil
}

// terminalReceiptBytes sizes the five-field AttemptTerminal encoding, including eventual observation, without
// allocating its condition or body. body and match are byte lengths or independent inclusive ceilings; a body
// ceiling below the catalog maximum cannot fund all encodable statuses. A match ceiling must come from the version
// producer, not an observed ETag. The portable protobuf ceiling is only a leaf bound, not a marshaler check
// or a provider admission limit. This excludes enclosing fields and all other promises, and reserves nothing.
func terminalReceiptBytes(ctx context.Context, body, match uint32) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if body == 0 || body > maxRecordBytes || match < 2 {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("terminal receipt needs a nonempty encodable body and a bounded strong condition"))
	}
	var hash [sha256.Size]byte
	fixed := proto.Size(&dispatch.AttemptTerminal{OperationId: "00000000-0000-4000-8000-000000000000", Sha256: hash[:], Observed: true})
	// Field 2 is the exact If-Match, field 3 the exact terminal body. Add lengths in int64, not machine int.
	field := func(n protowire.Number, size uint32) int64 {
		return int64(protowire.SizeTag(n)+protowire.SizeVarint(uint64(size))) + int64(size)
	}
	total := int64(fixed) + field(2, match) + field(3, body)
	if total > math.MaxInt32 {
		return 0, unsupported(ctx, "terminal receipt exceeds the protobuf message size limit")
	}
	return total, nil
}
