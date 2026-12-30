package duckdb

import (
	"fmt"
	"math"
	"math/big"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/element-of-surprise/iceflow/internal/civildate"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// ProjectArgs specifies one source-free projection on a caller-owned database and compiler.
type ProjectArgs struct {
	// Database is a trusted, isolated DuckDB database whose configuration and lifetime the caller owns.
	Database *sqldb.DB
	// Compiler supplies the caller's positive traversal limits and the supported typed expressions.
	Compiler *compile.Compiler
	// Plan is a frozen typed request, not caller-supplied SQL or a prepared statement.
	Plan model.Query
	// Bytes bounds the encoded Batch, including its schema and also when a filter returns no row.
	Bytes int64
}

// validate refuses missing dependencies, a missing plan, and any external relation before calling the database.
func (a ProjectArgs) validate(ctx context.Context) error {
	if a.Bytes <= 0 || a.Compiler == nil || a.Database == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("projection requires a compiler, database and positive result bound"))
	}
	plan := a.Plan.Wire()
	if plan == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("missing projection plan"))
	}
	if plan.From != nil {
		return errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation, errors.Join(errors.New("projection requires a source-free plan"), errors.ErrPermanent))
	}
	return nil
}

// Project compiles a source-free query and collects zero or one row into a frozen batch. Positions and exact types
// come from the compiled schema, never the native labels. SQL NULL retains its declared type. Refusals, cancellation
// and row or close failures return no batch. The caller owns admission, the database and all native resource limits;
// the encoded byte bound is not a native memory bound. Exceeding a frozen model result limit is permanent
// ResourceExhausted. Project grants no authority and accepts no table binding.
func Project(ctx context.Context, args ProjectArgs) (out model.Batch, err error) {
	if err := ctx.Err(); err != nil {
		return out, err
	}
	if err := args.validate(ctx); err != nil {
		return out, err
	}
	stmt, err := args.Compiler.Query(ctx, compile.QueryArgs{Plan: args.Plan})
	if err != nil {
		return out, err
	}
	return collect(ctx, args.Database, stmt, 1, args.Bytes)
}

// RowsProject supplies isolated native compute for one caller-authorized, materialized relation, or for the bounded
// comparison join or cross join of two.
type RowsProject struct {
	// Database is a caller-owned DuckDB configured with external access disabled and native resource limits.
	Database *sqldb.DB
	// Compiler supplies positive traversal limits and checks the binding against the plan.
	Compiler *compile.Compiler
	// Rows supplies one table, its field-ID-ordered batch and the typed query over it, and for a join plan the
	// second table and batch in [compile.RowsArgs.Right].
	Rows compile.RowsArgs
	// Bytes is the inclusive maximum encoded result size, including its schema.
	Bytes int64
}

// ProjectRows executes one statement over the bounded, parameterized CTEs returned by [compile.Compiler.Rows]. It
// exposes no external scan or registered table, accepts no raw SQL and returns an owned batch only after the native
// rows close. Its caller owns authorization and the connection's lifetime and resource limits. It does not provide
// backpressure. A join's fixed worst-case profile is checked during compilation, before execution; Bytes is still
// enforced on the actual result.
// The frozen result's message-occurrence and expanded-payload limits are independent of Bytes; exceeding either
// is permanent ResourceExhausted.
func ProjectRows(ctx context.Context, a RowsProject) (model.Batch, error) {
	if a.Database == nil || a.Compiler == nil || a.Bytes <= 0 {
		return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("missing materialized query resources"))
	}
	stmt, err := a.Compiler.Rows(ctx, a.Rows)
	if err != nil {
		return model.Batch{}, err
	}
	return collect(ctx, a.Database, stmt, 4096, a.Bytes)
}

// ProjectWindow runs one row-local projection over only the requested input window on one materialized
// table. It submits one bounded VALUES relation, not the whole input with a LIMIT. It accepts no filter, joins,
// aggregation, ordering, DISTINCT or pagination. Fields, literals and supported scalar expressions are allowed.
// The compiler validates the selected binding and enforces its bounds on this window.
// Bytes bounds this window's entire result, not a series of
// calls. A successful empty window has the projected schema. The caller owns authorization, input materialization
// and cumulative limits; this neither opens a cursor nor proves anything about rows outside the window.
func ProjectWindow(ctx context.Context, a RowsProject, offset, count int) (model.Batch, error) {
	if err := ctx.Err(); err != nil {
		return model.Batch{}, err
	}
	if a.Database == nil || a.Compiler == nil || a.Bytes <= 0 {
		return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("missing window projection resources"))
	}
	b, err := a.Rows.Batch.RowWindow(ctx, offset, count)
	if err != nil {
		return model.Batch{}, err
	}
	a.Rows.Batch = b
	stmt, err := a.Compiler.WindowRows(ctx, a.Rows)
	if err != nil {
		return model.Batch{}, err
	}
	return collect(ctx, a.Database, stmt, b.NumRows(), a.Bytes)
}

// ProjectTable projects every field of a caller-selected flat source by stable ID in schema order and requires
// the result to equal its complete original typed row bag, including multiplicities. It checks the materialized
// schema's field and byte limits before copying the schema. An input batch exceeding the output byte limit cannot
// yield an equal row bag, so it is refused before compiling or executing the projection. It trusts the input
// selection and inherits [ProjectRows]'s compute, lifetime and output bounds; it does not read or authenticate storage.
func ProjectTable(ctx context.Context, db *sqldb.DB, compiler *compile.Compiler, src compile.RowsSource, limit int64) (model.Batch, error) {
	if err := ctx.Err(); err != nil {
		return model.Batch{}, err
	}
	if src.Batch == (model.Batch{}) {
		return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("whole-table projection needs a hydrated schema and batch"))
	}
	schema, err := src.Table.GetSchema().MaterializedWire(ctx)
	if err != nil {
		return model.Batch{}, err
	}
	if db == nil || compiler == nil || limit <= 0 {
		return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("missing materialized query resources"))
	}
	if int64(src.Batch.EncodedBytes()) > limit {
		return model.Batch{}, projectionSizeError(ctx)
	}
	name := src.Table.GetName()
	scan := &pb.Scan{Table: &pb.TableIdentifier{Namespace: name.Namespace(), Name: name.Name()}}
	q := &pb.QueryPlan{From: &pb.Relation{Source: &pb.Relation_Table{Table: scan}}}
	for _, field := range schema.Fields {
		col := &pb.ColumnReference{Column: &pb.ColumnReference_FieldId{FieldId: field.Id}}
		expr := &pb.Expression{Node: &pb.Expression_Column{Column: col}}
		q.Select = append(q.Select, &pb.Projection{Expression: expr, Label: field.Name})
	}
	plan, err := model.FreezeQuery(ctx, q)
	if err != nil {
		return model.Batch{}, err
	}
	got, err := ProjectRows(ctx, RowsProject{Database: db, Compiler: compiler, Bytes: limit,
		Rows: compile.RowsArgs{Table: src.Table, Batch: src.Batch, Plan: plan}})
	if err != nil {
		return model.Batch{}, err
	}
	same, err := got.SameRowBag(ctx, src.Batch)
	if err != nil {
		return model.Batch{}, err
	}
	if !same {
		return model.Batch{}, errors.ErrInvalidArgument(ctx, errors.New("projection differs from selected table rows"))
	}
	return got, nil
}

// projectionSizeError reports that a result cannot fit the caller's encoded byte budget.
func projectionSizeError(ctx context.Context) error {
	return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted, errors.New("projection exceeds encoded batch limit"))
}

// collect executes one compiler-owned statement and freezes its positional rows within the given logical bounds.
// It requires exactly one result set, counts each length-delimited Row once and separately charges the model's
// message and expanded payload bounds.
func collect(ctx context.Context, db *sqldb.DB, stmt engine.Statement, maxRows int, maxBytes int64) (out model.Batch, err error) {
	wire := &pb.Batch{Schema: stmt.Result.Wire()}
	graphLimit := func() error {
		return errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.Join(errors.New("projection exceeds frozen batch message limit"), errors.ErrPermanent))
	}
	// ResultColumn + DataType (or Scalar + DataType per row), plus each nested DecimalType.
	columnMessages := 2 * len(wire.Schema.Columns)
	for _, col := range wire.Schema.Columns {
		if col.Type.GetDecimal() != nil {
			columnMessages++
		}
	}
	room := model.MaxMessageOccurrences - 2 - columnMessages
	if room < 0 {
		return out, graphLimit()
	}
	// Schema labels, text, coefficients, binary and UUID bytes have chargeable payload.
	payload := model.MaxExpandedPayloadBytes
	for _, col := range wire.Schema.Columns {
		payload -= len(col.Label) // The frozen schema already fits the model limit.
	}
	total := int64(proto.Size(wire))
	if total > maxBytes {
		return out, projectionSizeError(ctx)
	}
	rows, err := db.Query(ctx, stmt.Query, stmt.Args.Copy()...)
	if err != nil {
		return out, projectionError(ctx, err)
	}
	defer func() {
		if err = finishObservation(ctx, rows, err); err != nil {
			out = model.Batch{}
		}
	}()
	cols, err := rows.ColumnTypes()
	if err != nil {
		return out, projectionError(ctx, err)
	}
	if len(cols) != len(wire.Schema.Columns) {
		return out, projectionError(ctx, errors.New("unexpected projection width"))
	}
	for i, col := range cols {
		want := nativeType(wire.Schema.Columns[i].Type)
		if want == "" || col.DatabaseTypeName() != want {
			return out, projectionError(ctx, fmt.Errorf("unexpected native projection type at column %d", i))
		}
	}
	values, dest := make([]any, len(cols)), make([]any, len(cols))
	for i := range dest {
		dest[i] = &values[i]
	}
	for rows.Next() {
		if len(wire.Rows) >= maxRows {
			return out, projectionError(ctx, errors.New("projection returned more rows than its input profile"))
		}
		if err := ctx.Err(); err != nil {
			return out, err
		}
		if err := rows.Scan(dest...); err != nil {
			return out, projectionError(ctx, err)
		}
		room -= 1 + columnMessages
		if room < 0 {
			return out, graphLimit()
		}
		row := &pb.Row{}
		for i, value := range values {
			if value == nil {
				room-- // Scalar.null is an additional message, not just an absent value.
				if room < 0 {
					return out, graphLimit()
				}
			}
			cell, err := projectionCell(ctx, wire.Schema.Columns[i].Type, value)
			if err != nil {
				return out, err
			}
			n := len(cell.GetText()) + len(cell.GetDecimal()) + len(cell.GetBinary()) + len(cell.GetUuid())
			if n > payload {
				return out, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
					errors.Join(errors.New("projection exceeds frozen batch payload limit"), errors.ErrPermanent))
			}
			payload -= n
			row.Values = append(row.Values, cell)
		}
		n := int64(protowire.SizeTag(2) + protowire.SizeBytes(proto.Size(row)))
		if n > maxBytes-total {
			return out, projectionSizeError(ctx)
		}
		total += n
		wire.Rows = append(wire.Rows, row)
	}
	if err := endSingleResult(ctx, rows); err != nil {
		return out, err
	}
	return model.FreezeBatch(ctx, wire)
}

// endSingleResult checks the end of a single-statement observation after Next returns false. An empty additional
// result set is still an unexpected result; a native iteration or transition failure must not produce usable data.
func endSingleResult(ctx context.Context, rows *sqldb.Rows) error {
	if rows.NextResultSet() {
		return projectionError(ctx, errors.New("native statement returned an unexpected result set"))
	}
	if err := rows.Err(); err != nil {
		return projectionError(ctx, err)
	}
	return ctx.Err()
}

// finishObservation closes the native rows and preserves any earlier refusal, cleanup failure and observed cancellation.
func finishObservation(ctx context.Context, rows *sqldb.Rows, err error) error {
	if cause := rows.Close(); cause != nil {
		err = errors.Join(err, projectionError(ctx, cause))
	}
	if cause := ctx.Err(); cause != nil && !errors.Is(err, cause) {
		err = errors.Join(err, cause)
	}
	return err
}

// nativeType returns the exact driver type name; fixed widths and decimal precisions are checked separately.
func nativeType(t *pb.DataType) string {
	if t.GetDecimal() != nil {
		return "HUGEINT"
	}
	if t.GetFixedBytes() != 0 {
		return "BLOB"
	}
	switch t.GetPrimitive() {
	case pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN:
		return "BOOLEAN"
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT32:
		return "INTEGER"
	case pb.PrimitiveType_PRIMITIVE_TYPE_DATE:
		return "DATE"
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIME:
		return "TIME"
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP:
		return "TIMESTAMP"
	case pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ:
		return "TIMESTAMPTZ"
	case pb.PrimitiveType_PRIMITIVE_TYPE_INT64:
		return "BIGINT"
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT32:
		return "FLOAT"
	case pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64:
		return "DOUBLE"
	case pb.PrimitiveType_PRIMITIVE_TYPE_STRING:
		return "VARCHAR"
	case pb.PrimitiveType_PRIMITIVE_TYPE_BINARY:
		return "BLOB"
	case pb.PrimitiveType_PRIMITIVE_TYPE_UUID:
		return "UUID"
	}
	return ""
}

// projectionCell maps a driver value without database/sql conversions or user-defined scanning callbacks.
// BLOB and UUID retain the caller-owned bytes from Scan into *any until the batch is frozen. Only UUID accepts
// exactly sixteen bytes under UUID column metadata; BLOB never acquires UUID semantics based on its length.
// DATE requires UTC midnight in the compiler's civil year range. TIME must be microsecond-aligned on the driver's
// UTC day 0001-01-01; its 24:00 representation is not Iceflow midnight. Malformed UTF-8 in VARCHAR is an engine fault.
// Both timestamp kinds require the driver's UTC representation in civil years 0001 through 9999 at microsecond precision.
// A decimal coefficient must be an exact HUGEINT within its declared precision; no scale conversion is performed.
func projectionCell(ctx context.Context, typ *pb.DataType, value any) (*pb.Scalar, error) {
	s := &pb.Scalar{Type: typ}
	var native string
	switch v := value.(type) {
	case nil:
		s.Value = &pb.Scalar_Null{Null: &pb.Null{}}
		return s, nil
	case bool:
		native, s.Value = "BOOLEAN", &pb.Scalar_Boolean{Boolean: v}
	case int32:
		native, s.Value = "INTEGER", &pb.Scalar_Integer{Integer: int64(v)}
	case *big.Int:
		d := typ.GetDecimal()
		if d == nil || v == nil || v.BitLen() > 127 {
			return nil, projectionError(ctx, errors.New("unexpected native decimal coefficient"))
		}
		text := v.String()
		if len(strings.TrimPrefix(text, "-")) > int(d.Precision) {
			return nil, projectionError(ctx, errors.New("native coefficient exceeds declared decimal precision"))
		}
		native, s.Value = "HUGEINT", &pb.Scalar_Decimal{Decimal: text}
	case time.Time:
		if kind := typ.GetPrimitive(); kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP || kind == pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ {
			if v.Location() != time.UTC || v.Year() < 1 || v.Year() > 9999 || v.Nanosecond()%1000 != 0 {
				return nil, projectionError(ctx, errors.New("native timestamp outside supported civil microseconds"))
			}
			native, s.Value = nativeType(typ), &pb.Scalar_Temporal{Temporal: v.UnixMicro()}
			break
		}
		if typ.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_TIME {
			elapsed := v.Sub(time.Time{})
			if v.Location() != time.UTC || elapsed < 0 || elapsed >= 24*time.Hour || elapsed%time.Microsecond != 0 {
				return nil, projectionError(ctx, errors.New("native TIME outside microsecond day"))
			}
			native, s.Value = "TIME", &pb.Scalar_Temporal{Temporal: elapsed.Microseconds()}
			break
		}
		days, ok := civildate.FromUTC(v)
		if !ok {
			return nil, projectionError(ctx, errors.New("native DATE is not supported UTC midnight"))
		}
		native, s.Value = "DATE", &pb.Scalar_Temporal{Temporal: days}
	case int64:
		native, s.Value = "BIGINT", &pb.Scalar_Integer{Integer: v}
	case float32:
		native, s.Value = "FLOAT", &pb.Scalar_Float32Bits{Float32Bits: math.Float32bits(v)}
	case float64:
		native, s.Value = "DOUBLE", &pb.Scalar_Float64Bits{Float64Bits: math.Float64bits(v)}
	case string:
		if !utf8.ValidString(v) {
			return nil, projectionError(ctx, errors.New("native VARCHAR contains invalid UTF-8"))
		}
		native, s.Value = "VARCHAR", &pb.Scalar_Text{Text: v}
	case []byte:
		if width := typ.GetFixedBytes(); width != 0 && uint64(len(v)) != uint64(width) {
			return nil, projectionError(ctx, errors.New("native BLOB differs from declared fixed width"))
		}
		native, s.Value = "BLOB", &pb.Scalar_Binary{Binary: v}
		if typ.GetPrimitive() == pb.PrimitiveType_PRIMITIVE_TYPE_UUID {
			if len(v) != 16 {
				return nil, projectionError(ctx, errors.New("native UUID must contain sixteen bytes"))
			}
			native, s.Value = "UUID", &pb.Scalar_Uuid{Uuid: v}
		}
	default:
		return nil, projectionError(ctx, fmt.Errorf("unsupported native projection value type %T", value))
	}
	if native != nativeType(typ) {
		return nil, projectionError(ctx, errors.New("native projection value differs from declared type"))
	}
	return s, nil
}

// projectionError classifies a native failure without replacing cancellation with an engine fault.
func projectionError(ctx context.Context, cause error) error {
	if err := ctx.Err(); err != nil {
		return errors.Join(err, cause)
	}
	return errors.E(ctx, errors.CatInternal, errors.TypeInternal, cause)
}
