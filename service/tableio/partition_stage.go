package tableio

import (
	"github.com/apache/arrow-go/v18/arrow"
	"github.com/apache/arrow-go/v18/arrow/array"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
)

// FlatLayout captures one flat read's metadata reference, schema and default partition spec. It holds no rows,
// credential, registration or permission. Its zero value cannot stage files.
type FlatLayout struct {
	table    model.TableID
	metadata model.ObjectRef
	snapshot isset.Int64
	schema   model.Schema
	spec     int
	column   int
	field    int
	void     bool
	// mixedFiles rules out a single-file merge when any live spec differs from the default or tuples differ.
	mixedFiles bool
	identity   isset.Int64
	kind       identityKind
}

// DataSnapshot returns the native current snapshot ID observed during the flat scan. It is unset both for
// metadata with no current snapshot and for an uncaptured layout; it is not an Iceflow catalog snapshot.
func (l FlatLayout) DataSnapshot() isset.Int64 { return l.snapshot }

// CheckMetadataSize compares a supplied byte length with the flat scan's observed metadata length.
// Zero requests no comparison. A mismatch returns PreconditionFailed; success confers no read or write authority.
func (l FlatLayout) CheckMetadataSize(ctx context.Context, size int64) error {
	if size != 0 && size != l.metadata.Size {
		return errors.E(ctx, errors.CatConflict, errors.TypePreconditionFailed, errors.New("selected metadata size differs from stored bytes"))
	}
	return ctx.Err()
}

// FlatPartitionFile describes one disposable sealed file, not a persisted Iceberg data-file record.
type FlatPartitionFile struct {
	// File is owned by the caller on success; close it to remove the file and release its reservation.
	File staging.File
	// Content records the exact size and SHA-256 observed by the staging seal.
	Content staging.Content
	// Table and Metadata identify the layout; Metadata.Size is the observed metadata byte count, even when the
	// catalog reference omitted it. Neither identifies the authority or provenance of the caller's supplied rows.
	Table    model.TableID
	Metadata model.ObjectRef
	// SpecID is the selected default partition spec ID, including zero.
	SpecID int
	// PartitionField is the partition field ID (not the source schema field ID), or zero for an unpartitioned spec.
	PartitionField int
	// Identity holds a Boolean (false=0, true=1), integer, epoch day or microsecond; unset means NULL or an empty spec.
	Identity isset.Int64
	// Rows counts the physical rows supplied to the encoder; zero-row images produce no file.
	Rows    int64
	metrics *flatMetrics
	kind    identityKind
}

// StagePartition validates and encodes a nonempty image as one file under its captured layout, without splitting rows.
// The supplied schema must equal the captured schema, and positional label, type, provenance and scope requirements
// of [StageFlatParquet] apply. Only an empty spec or one nullable Boolean, integer or temporal identity is supported. A second
// partition value is refused before file creation. The same validated record provides the partition and encoded rows.
// Failure returns a zero result; the scope owns any failed cleanup. No currentness, upload, Iceberg
// manifest, transaction validation or publication is established. The layout is not a read or write capability.
func (rows FlatTable) StagePartition(ctx context.Context, scope staging.Scope, ceiling int64) (FlatPartitionFile, error) {
	var zero FlatPartitionFile
	l := rows.Layout
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	if l.table.IsZero() || !l.schema.Equal(rows.Schema) || rows.Batch.NumRows() == 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("partition staging needs a selected layout and nonempty matching image"))
	}
	if l.void {
		return zero, flatRefusal(ctx, "cannot stage a void partition spec as an empty tuple")
	}
	a := parquetStage{schema: l.schema, batch: rows.Batch, bytes: ceiling, schemaOrder: true}
	record, err := a.record(ctx)
	if err != nil {
		return zero, err
	}
	defer record.Release()
	return l.stageRecord(ctx, record, scope, ceiling)
}

// stageRecord checks the identity tuple of the exact nonempty layout-bound record it passes to the encoder.
func (l FlatLayout) stageRecord(ctx context.Context, r arrow.RecordBatch, scope staging.Scope, ceiling int64) (FlatPartitionFile, error) {
	var zero FlatPartitionFile
	var value isset.Int64
	at, kind, err := l.identityColumn(ctx, r)
	if err != nil {
		return zero, err
	}
	if at != nil {
		value = at(0)
		for i := 1; i < int(r.NumRows()); i++ {
			if err := ctx.Err(); err != nil {
				return zero, err
			}
			if at(i) != value {
				return zero, errors.ErrInvalidArgument(ctx, errors.New("one staged file cannot span identity partitions"))
			}
		}
	}
	metrics := &flatMetrics{}
	f, err := encodeParquet(ctx, r, scope, ceiling, metrics)
	if err != nil {
		return zero, err
	}
	return FlatPartitionFile{File: f.file, Content: f.content, Table: l.table, Metadata: l.metadata,
		SpecID: l.spec, PartitionField: l.field, Identity: value, Rows: r.NumRows(), metrics: metrics, kind: kind}, nil
}

// partitionValues reads signed integer identities without interpreting the bytes of a NULL slot.
func partitionValues[T ~int32 | ~int64](col arrow.Array, values []T) func(int) isset.Int64 {
	return func(i int) isset.Int64 {
		if col.IsNull(i) {
			return isset.Int64{}
		}
		return isset.Int64{}.Set(int64(values[i]))
	}
}

// identityColumn binds the identity accessor and reports the native type used to re-encode that manifest tuple.
// Unpartitioned records need no accessor. The accessor borrows the record until staging finishes.
func (l FlatLayout) identityColumn(ctx context.Context, r arrow.RecordBatch) (func(int) isset.Int64, identityKind, error) {
	if l.column < 0 {
		return nil, 0, nil
	}
	switch col := r.Column(l.column).(type) {
	case *array.Boolean:
		return func(i int) isset.Int64 {
			if col.IsNull(i) {
				return isset.Int64{}
			}
			return isset.Int64{}.Set(booleanRank(col.Value(i)))
		}, boolIdentity, nil
	case *array.Int64:
		return partitionValues(col, col.Int64Values()), longIdentity, nil
	case *array.Int32:
		return partitionValues(col, col.Int32Values()), intIdentity, nil
	case *array.Date32:
		return partitionValues(col, col.Date32Values()), dateIdentity, nil
	case *array.Time64:
		return partitionValues(col, col.Time64Values()), timeIdentity, nil
	case *array.Timestamp:
		return partitionValues(col, col.TimestampValues()), timestampIdentity, nil
	}
	return nil, 0, errors.E(ctx, errors.CatInternal, errors.TypeInternal, errors.New("identity bound to an unsupported physical type"))
}
