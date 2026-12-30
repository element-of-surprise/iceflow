package maintenance

import (
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
	"github.com/gostdlib/db/sqldb"
)

// CompactionPreviewArgs supplies one exact read selection, bounded native compute and caller-owned staging.
type CompactionPreviewArgs struct {
	// Catalog and Tables read the selected graph under fresh cursor admission.
	Catalog *catalog.Store
	Tables  *tableio.Manager
	// Read must identify the exact catalog record and table head.
	Read tableio.MetadataRead
	// Database is caller-owned DuckDB configured with external access disabled and native resource limits.
	Database *sqldb.DB
	// Compiler bounds compilation of the stable-ID projection.
	Compiler *compile.Compiler
	// Staging owns any failed file cleanup.
	Staging staging.Scope
	// SmallBytes is the inclusive per-input file ceiling; BatchBytes and FileBytes bound the encoded
	// projection result and staged file respectively. Each must be positive and at most 4 MiB.
	SmallBytes, BatchBytes, FileBytes int64
}

// validate refuses incomplete compute or logical limits before read admission.
func (a CompactionPreviewArgs) validate(ctx context.Context) error {
	if a.Catalog == nil || a.Tables == nil || a.Database == nil || a.Compiler == nil || a.Staging == (staging.Scope{}) ||
		min(a.SmallBytes, a.BatchBytes, a.FileBytes) <= 0 || max(a.SmallBytes, a.BatchBytes, a.FileBytes) > 4*sizes.MiB {
		return errors.ErrInvalidArgument(ctx, errors.New("compaction preview requires bounded input, native projection and staging"))
	}
	return ctx.Err()
}

// PreviewCompaction captures a bounded exact table through [tableio.Manager.CaptureCompaction]. If eligible
// and nonempty it projects all fields through DuckDB, checks the complete typed row bag, then stages one sealed
// Parquet file with the captured layout. No eligible data returns nil without error. On success the caller owes
// File.Close; failure returns no file and the scope retains any failed cleanup. No writer registration is
// established; the result is not replacement metadata, an upload, a currentness check or publication authority.
func PreviewCompaction(ctx context.Context, a CompactionPreviewArgs) (*tableio.FlatPartitionFile, error) {
	if err := a.validate(ctx); err != nil {
		return nil, err
	}
	c, err := a.Tables.CaptureCompaction(ctx, a.Catalog, a.Read, a.SmallBytes)
	if err != nil || c == nil {
		return nil, err
	}
	if c.Rows.Batch.NumRows() == 0 {
		return nil, nil
	}
	rows := c.Rows
	src := compile.RowsSource{Table: c.Image.Table.SetSchema(rows.Schema), Batch: rows.Batch}
	rows.Batch, err = duckdb.ProjectTable(ctx, a.Database, a.Compiler, src, a.BatchBytes)
	if err != nil {
		return nil, err
	}
	file, err := rows.StagePartition(ctx, a.Staging, a.FileBytes)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, errors.Join(err, file.File.Close(context.WithoutCancel(ctx)))
	}
	return &file, nil
}
