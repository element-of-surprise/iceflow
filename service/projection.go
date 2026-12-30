package service

import (
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"github.com/gostdlib/base/concurrency/sync"
	"github.com/gostdlib/db/sqldb"
)

// ProjectionFrontendArgs supplies already-established catalog authority and isolated native compute. Neither
// resource is owned by the frontend; keep both alive until its Shutdown has joined all calls.
type ProjectionFrontendArgs struct {
	// Store authenticates transport and admission with the same access provider and checks all catalog grants.
	Store *catalog.Store
	// Database must be a trusted isolated DuckDB configured with external access disabled and native limits.
	Database *sqldb.DB
	// Tables optionally enables DescribeTable through protected metadata reads. It must be a caller-owned
	// manager for the same scope with a verified cache; keep it and its dependencies alive through Shutdown.
	Tables *tableio.Manager
	// FlatReads opts into durable reads over one declared, currently granted table in the verified flat-file
	// profile. It requires Tables and does not enable cursors, arbitrary SQL, writes or row replay.
	FlatReads bool
	// JoinedReads separately opts into bounded direct comparison joins and cross joins over two protected flat tables.
	// It requires Tables and does not enable single-table reads or stored result replay.
	JoinedReads bool
	// StreamRows enables nonresumable ExecuteQuery over one protected table when positive. It bounds rows
	// per page; Bytes also caps each encoded page. Zero leaves the streaming RPC unsupported.
	StreamRows int
	// WindowedStream requires positive StreamRows. It restricts nonresumable streaming to row-local projections
	// and charges Bytes across encoded reply pages. Each fetch executes at most StreamRows protected input rows.
	WindowedStream bool
	// Limits bounds compilation of each query.
	Limits compile.Limits
	// Concurrent bounds executions and protected schema reads together, including catalog work and cleanup.
	// There is no admission queue.
	Concurrent int
	// RequestBytes bounds the encoded ExecuteTransaction request before cloning and again after normalization,
	// and the complete ExecuteQuery request before copying its plan or selecting its snapshot.
	// It is independent of the result batch limit and does not bound the transport's earlier decode.
	RequestBytes int64
	// Bytes bounds one encoded projection batch, including schema.
	Bytes int64
	// Lifetime bounds one execution call, before the catalog's possibly shorter registration expiry.
	Lifetime time.Duration
	// Cleanup bounds an independent release after known execution failure.
	Cleanup time.Duration
}

// validate checks required resources and execution limits. The compiler validates its own limits.
func (a ProjectionFrontendArgs) validate(ctx context.Context) error {
	if a.Store == nil || a.Database == nil || a.Concurrent <= 0 || a.RequestBytes <= 0 || a.Bytes <= 0 || a.Lifetime <= 0 || a.Cleanup <= 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("projection frontend needs a store, database and positive resource bounds"))
	}
	if a.StreamRows < 0 || uint64(a.StreamRows) > 1<<32-1 || a.WindowedStream && a.StreamRows == 0 {
		return errors.ErrInvalidArgument(ctx, errors.New("invalid projection stream page count"))
	}
	if (a.FlatReads || a.JoinedReads || a.StreamRows > 0) && a.Tables == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("flat reads require a scoped table reader"))
	}

	return nil
}

// stream keeps a shared execution slot until delivery and independent registration cleanup have returned.
func (f *projectionFrontend) stream(ctx context.Context, a query.FlatRequestArgs, r *pb.ExecuteQueryRequest, send querySender) error {
	call, leave, err := f.acquire(ctx)
	if err != nil {
		return err
	}
	defer leave()
	a.Store, a.Tables, a.Database, a.Compiler = f.args.Store, f.args.Tables, f.args.Database, f.compiler
	a.RequestBytes, a.ResultBytes, a.Windowed = f.args.RequestBytes, f.args.Bytes, f.args.WindowedStream
	a.Limits = query.Limits{Rows: f.args.StreamRows, Bytes: f.args.Bytes, Idle: f.args.Lifetime,
		Lifetime: f.args.Lifetime, CloseTimeout: f.args.Cleanup}
	return a.Stream(call, r, send)
}

// projectionFrontend borrows its inputs and holds a slot until the entire durable read returns.
type projectionFrontend struct {
	args     ProjectionFrontendArgs
	compiler *compile.Compiler
	slots    sync.Semaphore
}

// NewProjectionFrontend serves authorized catalog metadata, outcome-only lookup and new source-free durable
// reads. With Tables it also serves DescribeTable under a fresh read registration. Only with explicit FlatReads
// does it accept one-table durable reads; JoinedReads independently enables bounded two-table joins. Positive
// StreamRows enables nonresumable single-table streaming without enabling either durable profile or cursor handles.
// It never opens a database, initializes a catalog or accepts mutations. Its
// metadata policy has no configured administrators. The caller owns transport startup and all resources.
func NewProjectionFrontend(ctx context.Context, args ProjectionFrontendArgs) (*Application, error) {
	if err := args.validate(ctx); err != nil {
		return nil, err
	}
	c, err := compile.New(ctx, args.Limits)
	if err != nil {
		return nil, err
	}
	p, err := authorize.New(ctx, authorize.NewArgs{Catalog: args.Store})
	if err != nil {
		return nil, err
	}
	f := &projectionFrontend{args: args, compiler: c, slots: sync.NewSemaphore(args.Concurrent)}
	app := &Application{auth: args.Store, metadata: args.Store, policy: p, projection: f, life: lifecycle{open: true}}
	if args.Tables != nil {
		app.readSchema = func(ctx context.Context, r tableio.MetadataRead) (model.Schema, error) {
			return args.Tables.ReadSchema(ctx, args.Store, r)
		}
		app.schemaLifetime, app.schemaClose = args.Lifetime, args.Cleanup
	}
	return app, nil
}

// acquire reserves one slot without waiting for another call. Its release must follow all dependent cleanup.
func (f *projectionFrontend) acquire(ctx context.Context) (context.Context, func(), error) {
	if !f.slots.TryAcquire() {
		return ctx, nil, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
			errors.New("projection capacity exhausted"), errors.WithLogLevel(errors.LevelWarn))
	}
	call, cancel := context.WithTimeout(ctx, f.args.Lifetime)
	return call, func() { cancel(); f.slots.Release() }, nil
}

// execute binds the proven transport principal to the typed command, passes its fresh credential to the Store
// and runs only the configured projection shapes. A table scan uses the durable admission's exact catalog record.
// Saturation never waits or creates an identity.
func (f *projectionFrontend) execute(ctx context.Context, cred auth.Credential, wire *pb.ExecuteTransactionRequest) (model.Receipt, error) {
	ctx, release, err := f.acquire(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer release()
	p, err := auth.Principal(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	req, err := model.FreezeBoundedRequest(ctx, p, wire, 1, f.args.RequestBytes)
	if err != nil {
		return model.Receipt{}, err
	}
	if err := req.CheckLimits(ctx, 1, f.args.RequestBytes); err != nil {
		return model.Receipt{}, err
	}
	deadline, _ := ctx.Deadline()
	if requested := wire.GetDeadline().AsTime(); requested.Before(deadline) {
		deadline = requested
	}
	call := transaction.ProjectionRead{Store: f.args.Store, Credential: cred,
		Request: req, Deadline: deadline, Cleanup: f.args.Cleanup, Evaluate: f.evaluate}
	if f.args.FlatReads {
		call.EvaluateTable = func(ctx context.Context, in transaction.TableInput, op, result model.Query) (model.Batch, error) {
			stop, _ := ctx.Deadline()
			data, err := f.args.Tables.ReadFlatTable(ctx, f.args.Store, tableio.MetadataRead{
				Table: in.Table, Snapshot: in.Snapshot, Record: in.Record, Credential: in.Credential, Deadline: stop, CloseTimeout: f.args.Cleanup,
			})
			if err != nil {
				return model.Batch{}, err
			}
			source := compile.RowsArgs{Table: in.Table.SetSchema(data.Schema), Batch: data.Batch}
			var batch model.Batch
			for _, q := range [...]model.Query{op, result} {
				source.Plan = q
				batch, err = duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: f.args.Database, Compiler: f.compiler,
					Rows: source, Bytes: f.args.Bytes})
				if err != nil {
					return model.Batch{}, err
				}
			}
			return batch, nil
		}
	}
	if f.args.JoinedReads {
		call.EvaluateJoin = f.evaluateJoin
	}
	return transaction.RunProjectionRead(ctx, call)
}

// evaluateJoin scans each distinct admitted entry once, then evaluates both plans on the same frozen batches.
// For a self-join the compiler still charges both logical inputs against its bounds.
func (f *projectionFrontend) evaluateJoin(ctx context.Context, in transaction.JoinedInput, op, result model.Query) (model.Batch, error) {
	stop, _ := ctx.Deadline()
	read := tableio.MetadataRead{Table: in.Tables[0], Snapshot: in.Snapshot, Record: in.Record,
		Credential: in.Credential, Deadline: stop, CloseTimeout: f.args.Cleanup}
	var pair [2]tableio.FlatTable
	var err error
	if in.Tables[0].GetName() == in.Tables[1].GetName() {
		pair[0], err = f.args.Tables.ReadFlatTable(ctx, f.args.Store, read)
		pair[1] = pair[0]
	} else {
		pair, err = f.args.Tables.ReadProjectionPair(ctx, f.args.Store, read, in.Tables[1])
	}
	if err != nil {
		return model.Batch{}, err
	}
	source := compile.RowsArgs{Table: in.Tables[0].SetSchema(pair[0].Schema), Batch: pair[0].Batch,
		Right: &compile.RowsSource{Table: in.Tables[1].SetSchema(pair[1].Schema), Batch: pair[1].Batch}}
	var batch model.Batch
	for _, q := range [...]model.Query{op, result} {
		source.Plan = q
		batch, err = duckdb.ProjectRows(ctx, duckdb.RowsProject{Database: f.args.Database, Compiler: f.compiler,
			Rows: source, Bytes: f.args.Bytes})
		if err != nil {
			return model.Batch{}, err
		}
	}
	return batch, nil
}

// evaluate compiles and collects one native projection within the call's existing admission.
func (f *projectionFrontend) evaluate(ctx context.Context, q model.Query) (model.Batch, error) {
	return duckdb.Project(ctx, duckdb.ProjectArgs{Database: f.args.Database, Compiler: f.compiler, Plan: q, Bytes: f.args.Bytes})
}
