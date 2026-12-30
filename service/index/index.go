// Package index accelerates integrity checks while preserving pinned full-scan semantics.
package index

import (
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
)

// NewArgs binds the manager to its storage providers and logical index limits.
type NewArgs struct {
	// Catalog and Tables provide authenticated catalog selection and protected native and index reads.
	Catalog *catalog.Store
	Tables  *tableio.Manager
	// Store and Cache are the instance's Blob store and immutable file cache.
	Store blob.Store
	Cache *cache.Cache
	// MaximumRuns bounds the number of runs verified against one full scan.
	MaximumRuns int
	// RunBytes caps a built run and the total stored run bytes per verification. KeyBytes caps one encoded key.
	RunBytes int64
	KeyBytes int64
	// CodecVersion must select the implemented v1 codec.
	CodecVersion uint32
}

// validate requires the storage and protected read providers, positive limits and the implemented key codec.
func (a NewArgs) validate() error {
	if required.Missing(a.Store) || a.Cache == nil || a.Catalog == nil || a.Tables == nil {
		return errors.New("index manager requires storage, cache, catalog and protected table reader")
	}
	if a.MaximumRuns <= 0 || a.RunBytes <= 0 || a.KeyBytes <= 0 {
		return errors.New("index run count, run bytes and key bytes must be positive")
	}
	if a.CodecVersion != keyCodecVersion {
		return errors.New("index manager requires key codec version 1")
	}
	return nil
}

// Manager borrows its providers; verification does not make an index authoritative.
type Manager struct{ args NewArgs }

// New checks local configuration without opening or verifying any index. The caller retains its store and cache.
// Successful construction does not make an index authoritative or attest scan equivalence.
func New(ctx context.Context, args NewArgs) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Manager{args: args}, nil
}

type BuildArgs struct {
	Table        model.StagedTable
	Constraints  immutable.Slice[model.Constraint]
	Registration model.Registration
	Attempt      model.AttemptKey
}

type ProbeArgs struct {
	Index        model.IndexRef
	Keys         model.Batch
	Registration model.Registration
}

type Match struct {
	KeyIndex uint64
	Count    uint64
}

func (m *Manager) Build(ctx context.Context, args BuildArgs) (immutable.Slice[model.IndexRef], error) {
	panic("not implemented")
}
func (m *Manager) Probe(ctx context.Context, args ProbeArgs) (immutable.Slice[Match], error) {
	panic("not implemented")
}
