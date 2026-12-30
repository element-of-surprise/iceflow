package query

import (
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/db/sqldb"
)

// FlatRequestArgs supplies the trusted dependencies and configured ceilings for a typed single-table cursor.
type FlatRequestArgs struct {
	// Credential is this opening call's credential. Neither the pool nor the cursor retains it.
	Credential auth.Credential
	// Store admits registrations and checks this call's credential against current grants.
	Store *catalog.Store
	// Policy must read the same catalog as Store. It selects a snapshot and checks the stable source UUID.
	Policy *authorize.Policy
	// Tables reads the selected table through its verified cache.
	Tables *tableio.Manager
	// Database is a caller-owned isolated DuckDB with external access disabled and native limits.
	Database *sqldb.DB
	// Compiler lowers supported typed plans over protected native rows.
	Compiler *compile.Compiler
	// RequestBytes bounds the complete encoded opening or stream request before copying its plan or selecting a snapshot.
	RequestBytes int64
	// ResultBytes bounds the entire encoded materialized result, separately from any one page.
	// Windowed streams instead charge the sum of encoded reply pages, including repeated schemas.
	ResultBytes int64
	// Windowed opts Stream into row-local projections only, with one bounded native input window per page.
	// It has no effect on IssueRequest. The scan plans all manifests, then decodes one physical row group at a time.
	Windowed bool
	// Limits supplies the page, idle, hard lifetime and cleanup bounds. Idle must not exceed Lifetime.
	// Capacity is fixed by the issuing pool.
	Limits Limits
}

// validate checks required providers, byte ceilings and configured page and time limits before catalog selection.
func (a FlatRequestArgs) validate() error {
	if a.Store == nil || a.Policy == nil || a.Tables == nil || a.Database == nil || a.Compiler == nil {
		return errors.New("flat cursor request requires catalog, policy, verified tables, isolated compute and compiler")
	}
	if a.RequestBytes <= 0 || a.ResultBytes <= 0 {
		return errors.New("invalid flat cursor request or result byte limit")
	}
	return a.Limits.validatePages()
}

// IssueRequest opens a supported single-table projection for the authenticated principal in ctx. The request
// selects current or exact history and must supply a valid absolute deadline; catalog admission checks it against
// server time. Omitted page limits use server ceilings, present limits must both be positive and are clamped.
// The pool reserves before selection; no failed issue returns a handle. The opening grants no fetch authority.
func (p *FlatPagePool) IssueRequest(ctx context.Context, a FlatRequestArgs, req *pb.OpenCursorRequest) (FlatOpening, error) {
	if err := a.validate(); err != nil {
		return FlatOpening{}, errors.ErrInvalidArgument(ctx, err)
	}
	// This local stop is independent of the catalog deadline. Include selection in the elapsed lifetime.
	stop := time.Now().Add(a.Limits.Lifetime)
	ctx, cancel := context.WithDeadline(ctx, stop)
	defer cancel()
	return p.issue(ctx, func(call context.Context) (FlatPageArgs, error) {
		plan, err := model.FreezeCursorPlan(call, req, a.RequestBytes)
		if err != nil {
			return FlatPageArgs{}, err
		}
		return a.selectPages(call, req, plan, stop)
	})
}

// openingPage holds the requested absolute deadline and effective local page ceilings, not authority to fetch.
type openingPage struct {
	deadline time.Time
	rows     int
	bytes    int64
}

// opening checks the deadline representation without consulting local wall time. It clamps unsigned request values
// to the validated server ceilings before converting them to signed counts.
func (l Limits) opening(ctx context.Context, req *pb.OpenCursorRequest) (openingPage, error) {
	if err := req.GetDeadline().CheckValid(); err != nil {
		return openingPage{}, errors.ErrInvalidArgument(ctx, err)
	}
	rows, bytes := uint64(l.Rows), uint64(l.Bytes)
	if requested := req.GetLimits(); requested != nil {
		if requested.Rows == 0 || requested.Bytes == 0 {
			return openingPage{}, errors.ErrInvalidArgument(ctx, errors.New("explicit page limits must both be positive"))
		}
		rows, bytes = min(rows, uint64(requested.Rows)), min(bytes, requested.Bytes)
	}
	return openingPage{req.Deadline.AsTime(), int(rows), int64(bytes)}, nil
}

// selectPages authenticates the context principal before catalog selection. The resulting binding still requires
// independent pin admission and read authorization under the fixed local deadline.
func (a FlatRequestArgs) selectPages(call context.Context, req *pb.OpenCursorRequest, plan model.Query, stop time.Time) (FlatPageArgs, error) {
	page, err := a.Limits.opening(call, req)
	if err != nil {
		return FlatPageArgs{}, err
	}
	table := req.GetPlan().GetFrom().GetTable().GetTable()
	if table == nil {
		return FlatPageArgs{}, errors.E(call, errors.CatQuery, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("flat cursor requires one table scan"), errors.ErrPermanent))
	}
	principal, err := auth.Principal(call)
	if err != nil {
		return FlatPageArgs{}, err
	}
	caller, err := a.Store.Authenticate(call, a.Credential)
	if err != nil {
		return FlatPageArgs{}, err
	}
	if caller != principal {
		return FlatPageArgs{}, errors.ErrUnauthorized(call, errors.New("cursor credential does not prove the request principal"))
	}
	sel, err := a.Policy.ReadTable(call, &pb.DescribeTableRequest{Table: table, Snapshot: req.GetSnapshot()})
	if err != nil {
		return FlatPageArgs{}, err
	}
	return FlatPageArgs{Tables: a.Tables, Store: a.Store, Rows: page.rows, Bytes: page.bytes, Idle: a.Limits.Idle,
		hard: stop, Projection: &FlatProjection{Compiler: a.Compiler, Database: a.Database, Plan: plan, Bytes: a.ResultBytes},
		Read: tableio.MetadataRead{Credential: a.Credential, Table: sel.Table, Snapshot: sel.Snapshot, Record: sel.Record,
			Deadline: page.deadline, CloseTimeout: a.Limits.CloseTimeout}}, nil
}

// Stream runs a nonresumable single-table request under caller-provided capacity. It fetches each bounded page
// with fresh grants and calls send synchronously before fetching its successor. It holds the read root until
// send returns, including on failure, then attempts release under an independent timeout. A blocked send must
// cooperate with transport cancellation. No credential, result handle or registration is transferred.
func (a FlatRequestArgs) Stream(ctx context.Context, req *pb.ExecuteQueryRequest, send func(*pb.ExecuteQueryResponse) error) (err error) {
	if err := a.validate(); err != nil {
		return errors.ErrInvalidArgument(ctx, err)
	}
	if send == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("flat stream requires a page consumer"))
	}
	stop := time.Now().Add(a.Limits.Lifetime)
	ctx, cancel := context.WithDeadline(ctx, stop)
	defer cancel()
	plan, err := model.FreezeStreamPlan(ctx, req, a.RequestBytes)
	if err != nil {
		return err
	}
	args, err := a.selectPages(ctx, req.GetQuery(), plan, stop)
	if err != nil {
		return err
	}
	if a.Windowed {
		return args.streamFiles(ctx, send)
	}
	r, err := OpenFlatPages(ctx, args)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.WithoutCancel(ctx), a.Limits.CloseTimeout)
		defer cancel()
		if cause := r.Close(cleanup); cause != nil {
			err = errors.Join(err, cause)
		}
	}()
	snapshot := args.Read.Snapshot.String()
	for n := uint64(0); ; n++ {
		page, err := r.Fetch(ctx, a.Credential, n)
		if err != nil {
			return err
		}
		if err := ctx.Err(); err != nil {
			return err
		}
		eof := page.Eof
		if err := send(&pb.ExecuteQueryResponse{SnapshotId: snapshot, Page: page}); err != nil {
			return err
		}
		if eof {
			return ctx.Err()
		}
	}
}
