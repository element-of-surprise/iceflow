package catalog

import (
	"math"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/encoding/protowire"
)

// writerHistorySizes describes the proposed inline history's exact insertion and NEW sizes, and the independent
// ceilings on later status and registry bodies and strong target versions. A ceiling below the catalog maximum
// models a restricted schedule only and cannot fund a writer requiring all encodable outcomes. The caller must
// obtain version ceilings from the producers and ensure they cover the already known target conditions as well.
type writerHistorySizes struct {
	insert, newStatus      uint32
	laterStatus, laterReg  uint32
	statusTag, registryTag uint32
}

// historyBytes prices the proposed seven-effect WriterHistory wire layout in DESIGN.md, including the permanent
// observations or losing fences and both clears. It counts full encodings even for mutually exclusive paths,
// allocates no hypothetical body and changes no funding. It excludes its own enclosing tag and length, authority
// evidence, pending bytes, read/write I/O or transport staging. The current dispatcher cannot encode this history.
func (s writerHistorySizes) historyBytes(ctx context.Context) (int64, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if min(s.insert, s.newStatus, s.laterStatus, s.laterReg) == 0 ||
		max(s.insert, s.newStatus, s.laterStatus, s.laterReg) > maxRecordBytes || min(s.statusTag, s.registryTag) < 2 {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("writer history requires bounded target bodies and strong conditions"))
	}
	var total int64
	for i, body := range [...]uint32{s.insert, s.newStatus, s.laterStatus, s.laterStatus, s.laterReg, s.laterReg, s.laterReg} {
		tag := s.statusTag
		registry := i == 0 || i >= 4
		if registry {
			tag = s.registryTag
		}
		leaf, err := terminalReceiptBytes(ctx, body, tag)
		if err != nil {
			return 0, err
		}
		// The leased six-field shape has the same one-byte tags, plus its 36-byte gate lease ID.
		if registry {
			leaf += wireChild(3, 36)
		}
		total += wireChild(protowire.Number(i+1), leaf) + wireChild(protowire.Number(i+8), int64(tag))
	}
	if total > math.MaxInt32 {
		return 0, unsupported(ctx, "complete writer history exceeds the protobuf message size limit")
	}
	return total, nil
}
