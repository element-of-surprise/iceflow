// Package tableio owns Iceberg metadata and file preparation, but never publishes the catalog.
package tableio

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

type NewArgs struct {
	Store       blob.Store
	Cache       *cache.Cache
	UploadLimit int
}

// validate rejects missing storage or cache and nonpositive upload concurrency.
func (a NewArgs) validate() error {
	if required.Missing(a.Store) || a.Cache == nil || a.UploadLimit <= 0 {
		return errors.New("table I/O requires storage, a cache and a positive upload limit")
	}
	return nil
}

type Manager struct{ args NewArgs }

// New constructs a table I/O manager without opening files or taking ownership of the supplied store and cache.
// An already-canceled context takes precedence over invalid configuration, including a typed-nil store.
func New(ctx context.Context, args NewArgs) (*Manager, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Manager{args: args}, nil
}

type ScanArgs struct {
	Table        model.ImTable
	Registration model.Registration
	LogicalAlias string
	BindingID    uint32
}

type PrepareArgs struct {
	Base         model.ImTable
	Staged       model.StagedTable
	Transaction  model.TransactionID
	Attempt      model.AttemptID
	Registration model.Registration
	Operation    *pb.Operation
}

type RestoreArgs struct {
	Current      model.ImTable
	Source       model.ImTable
	Transaction  model.TransactionID
	Attempt      model.AttemptID
	Registration model.Registration
}

type ExpireArgs struct {
	Table        model.ImTable
	Registration model.Registration
	Retain       immutable.Slice[int64]
}

func (m *Manager) Scan(ctx context.Context, args ScanArgs) (engine.Binding, error) {
	panic("not implemented")
}
func (m *Manager) Prepare(ctx context.Context, args PrepareArgs) (model.ImTable, error) {
	panic("not implemented")
}
func (m *Manager) Restore(ctx context.Context, args RestoreArgs) (model.StagedTable, error) {
	panic("not implemented")
}

// Expire creates metadata only; physical deletion belongs to deletion-fenced maintenance.
func (m *Manager) Expire(ctx context.Context, args ExpireArgs) (model.ImTable, error) {
	panic("not implemented")
}

// ValidateSchema checks whether the flat Parquet writer can represent schema without renumbering its fields.
// It requires 1–64 boolean, int32, int64, float32, float64, date, time, microsecond timestamp, timestamptz, UUID,
// string, decimal (up to 38 digits), variable binary or fixed binary (up to 4 KiB) fields in a frozen table schema
// of at most 4 MiB encoded. It returns the context error if already canceled, otherwise permanent InvalidArgument for an
// absent or empty schema, UnsupportedSchema for an unmapped type (including nested
// fields), or ResourceExhausted above a format limit. It performs no I/O or row, constraint or evolution checks.
func (m *Manager) ValidateSchema(ctx context.Context, schema model.Schema) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	_, _, err := frozenParquetFields(ctx, schema)
	return err
}
