package transaction

import (
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// TableInput binds one admitted table to the exact catalog record for both protected scans.
type TableInput struct {
	// Table is the entry selected by durable admission, not a later lookup by name.
	Table model.ImTable
	// Snapshot is the admitted catalog snapshot ID.
	Snapshot model.SnapshotID
	// Record is the exact admitted catalog record location and digest.
	Record model.ObjectKey
	// Credential is used for protected access and must not be retained after evaluation.
	Credential auth.Credential
}

// JoinedInput contains the exact signed catalog record and its two admitted tables, in query source order.
type JoinedInput struct {
	// Tables are the left and right entries, respectively, from Snapshot. A self-join repeats the same entry.
	Tables [2]model.ImTable
	// Snapshot is the admitted catalog snapshot ID.
	Snapshot model.SnapshotID
	// Record binds Snapshot to its admitted location and digest.
	Record model.ObjectKey
	// Credential is the caller's admission credential for both protected scans; do not retain it after evaluation.
	Credential auth.Credential
}

// ProjectionRead describes one bounded read-only query and its post-operation result. Table and join evaluators
// independently opt into a direct scan or join; neither is needed for source-free reads.
type ProjectionRead struct {
	// Store is the actual catalog that authenticates the credential, admits and completes the read.
	Store *catalog.Store
	// Request is the principal-bound, frozen execute request. No writes are accepted.
	Request model.Request
	// Credential is authenticated by the catalog; no process identity or principal field substitutes for it.
	Credential auth.Credential
	// Evaluate is required only for a source-free request. It evaluates one frozen plan and returns only after all work,
	// including cancellation and cleanup, has joined. It is not an authorization or registration provider.
	Evaluate func(context.Context, model.Query) (model.Batch, error)
	// EvaluateTable optionally evaluates both plans, in order, against the same pinned entry and catalog record. It
	// must bind protected access to that record, return only the second result, and join all work before
	// returning. It is not a substitute for the catalog's plan construction or admission.
	EvaluateTable func(context.Context, TableInput, model.Query, model.Query) (model.Batch, error)
	// EvaluateJoin optionally evaluates the operation then its projection on the same pair of protected sources.
	// It must bind both reads to the supplied record, join cleanup and discard partial output on any failure.
	EvaluateJoin func(context.Context, JoinedInput, model.Query, model.Query) (model.Batch, error)
	// Deadline is the caller's admission ceiling; the catalog enforces the original requested deadline and its own cap.
	Deadline time.Time
	// Cleanup bounds the independent release attempt after a known pre-completion execution failure.
	Cleanup time.Duration
}

// readProjection holds the checked plans and their declared table names in source order. Names are used only
// to look up bindings after independent catalog admission. A zero name marks an unused slot.
type readProjection struct {
	op, result model.Query
	names      [2]model.TableName
}

// validate checks the operation and result boundary before I/O and records only their source names for pin
// selection and later binding, without recopying a frozen plan. The evaluator checks its supported expressions.
func (a ProjectionRead) validate(ctx context.Context) (readProjection, error) {
	var zero readProjection
	if a.Store == nil || a.Deadline.IsZero() || a.Cleanup <= 0 {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("incomplete projection read dependencies or time bounds"))
	}
	if a.Request == (model.Request{}) {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("missing frozen request"))
	}
	q, r, names, ok := a.Request.ProjectionRead()
	table, joined := names[0] != (model.TableName{}), names[1] != (model.TableName{})
	if !ok || joined && a.EvaluateJoin == nil || table && !joined && a.EvaluateTable == nil {
		return zero, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
			errors.Join(errors.New("both queries must use a supported declared source set"), errors.ErrPermanent))
	}
	if !table && a.Evaluate == nil {
		return zero, errors.ErrInvalidArgument(ctx, errors.New("source-free read requires an evaluator"))
	}
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	return readProjection{op: q, result: r, names: names}, nil
}

// RunProjectionRead admits and executes only a new durable projection read, never a mutation. An existing
// identity goes through result lookup bound to the same freshly authenticated principal, not execution or an
// implicit retry. A fresh pin protects the actual source set at its authenticated snapshot. Both evaluations and
// completion use the holder's original conservative expiry without renewal. If cancellation or expiry is already
// visible after pinning, release without dispatching compute. A known evaluation failure releases the read after
// the evaluator joins. After an evaluator returns without error, observed cancellation takes precedence over
// classifying its batch. Each returned batch must be present and fit its query's known output row bound;
// its positional labels and known types must match, and direct COUNT and total predicate columns must fit their
// unconditional domains. Neither frozen value is copied.
// All results require fresh caller authentication and current read access to their sources before delivery.
// A verified pre-write refusal releases the pin. A delivery refusal or uncertain completion never triggers
// compensation or a repeated write.
func RunProjectionRead(ctx context.Context, args ProjectionRead) (model.Receipt, error) {
	var zero model.Receipt
	if err := ctx.Err(); err != nil {
		return zero, err
	}
	read, err := args.validate(ctx)
	if err != nil {
		return zero, err
	}
	cmd, err := model.FreezeExecute(ctx, args.Request)
	if err != nil {
		return zero, err
	}
	id, err := args.Store.Identify(ctx, catalog.IdentityArgs{Command: cmd, Credential: args.Credential, Deadline: args.Deadline})
	if err != nil {
		return zero, err
	}
	if id.Existing {
		receipt, found, err := args.Store.Replay(ctx, args.Credential, cmd)
		if err == nil && !found {
			return zero, errors.E(ctx, errors.CatCatalog, errors.TypeNotFound, errors.New("previously observed command identity is absent"))
		}
		return receipt, err
	}
	table := read.names[0] != (model.TableName{})
	join := read.names[1] != (model.TableName{})
	var pin catalog.Pinned
	admit := catalog.IdentityArgs{Command: cmd, Credential: args.Credential, Deadline: id.Deadline}
	if join {
		pin, err = args.Store.PinJoinedRead(ctx, id, admit)
	} else if table {
		pin, err = args.Store.PinTableRead(ctx, id, admit)
	} else {
		pin, err = args.Store.Pin(ctx, catalog.PinArgs{Kind: catalog.PinDurableRead, Identity: &id, Command: cmd,
			Plan: &catalog.ExecutionPlan{}, Credential: args.Credential, Deadline: id.Deadline})
	}
	if err != nil {
		return zero, err
	}
	run, cancel := context.WithDeadline(ctx, pin.Registration.ExpiresAt)
	defer cancel()
	stop := func(cause error) (model.Receipt, error) {
		cleanup, end := context.WithTimeout(context.WithoutCancel(ctx), args.Cleanup)
		defer end()
		release := args.Store.Release(cleanup, catalog.ReleaseArgs{Registration: pin.Registration, Cause: cause})
		return zero, errors.Join(cause, release)
	}
	if err := run.Err(); err != nil {
		return stop(err)
	}
	var batch model.Batch
	if join {
		view, reads := pin.View, pin.Registration.Dependencies.Reads
		ref := view.Pointer.Snapshot
		input := JoinedInput{Snapshot: view.Snapshot.GetID(), Record: model.NewObjectKey(ref.Location, ref.Digest), Credential: args.Credential}
		for i, name := range read.names {
			if i == 1 && read.names[0] == name {
				input.Tables[1] = input.Tables[0]
				break
			}
			t, ok := view.Snapshot.GetTables().Get(name)
			admitted := reads.Len() == 1 && read.names[0] == read.names[1] && t.GetID() == reads.Get(0) ||
				reads.Len() == 2 && read.names[0] != read.names[1] && (t.GetID() == reads.Get(0) || t.GetID() == reads.Get(1))
			if !ok || !admitted || i == 1 && t.GetID() == input.Tables[0].GetID() {
				return stop(errors.E(run, errors.CatInternal, errors.TypeInternal, errors.New("join pin lost an admitted binding")))
			}
			input.Tables[i] = t
		}
		batch, err = args.EvaluateJoin(run, input, read.op, read.result)
		if err := evaluatedBatch(run, read.result, batch, err); err != nil {
			return stop(err)
		}
	} else if table {
		t, ok := pin.View.Snapshot.GetTables().Get(read.names[0])
		if !ok || pin.Registration.Dependencies.Reads.Len() != 1 || pin.Registration.Dependencies.Reads.Get(0) != t.GetID() {
			return stop(errors.E(run, errors.CatInternal, errors.TypeInternal, errors.New("single-read pin lost its admitted binding")))
		}
		ref := pin.View.Pointer.Snapshot
		input := TableInput{Table: t, Snapshot: pin.View.Snapshot.GetID(), Record: model.NewObjectKey(ref.Location, ref.Digest),
			Credential: args.Credential}
		batch, err = args.EvaluateTable(run, input, read.op, read.result)
		if err := evaluatedBatch(run, read.result, batch, err); err != nil {
			return stop(err)
		}
	} else {
		for _, query := range [...]model.Query{read.op, read.result} {
			if err := run.Err(); err != nil {
				return stop(err)
			}
			batch, err = args.Evaluate(run, query)
			if err := evaluatedBatch(run, query, batch, err); err != nil {
				return stop(err)
			}
		}
	}
	if err := run.Err(); err != nil {
		return stop(err)
	}
	finish := catalog.CompleteReadArgs{Pin: pin, Identity: id, Command: cmd, Result: immutable.NewSlice([]model.Batch{batch})}
	receipt, started, err := args.Store.CompleteReadForCaller(run, finish, args.Credential)
	if !started && err != nil {
		return stop(err)
	}
	if err == nil && run.Err() != nil {
		if cause := run.Err(); errors.Is(cause, context.DeadlineExceeded) {
			return zero, errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, cause)
		}
		return zero, errors.E(ctx, errors.CatRequest, errors.TypeCanceled, run.Err())
	}
	return receipt, err
}

// evaluatedBatch preserves the evaluator's own failure and refuses cancellation before inspecting returned rows.
// A live evaluator must return a batch that satisfies [model.Query.CheckOutput].
func evaluatedBatch(ctx context.Context, query model.Query, batch model.Batch, err error) error {
	if err != nil {
		return err
	}
	return query.CheckOutput(ctx, batch)
}
