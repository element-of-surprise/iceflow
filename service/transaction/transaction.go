// Package transaction coordinates durable admission, serializable validation, and outcome resolution.
package transaction

import (
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/admission"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

//go:generate go tool github.com/gostdlib/base/values/generators/union -n MaintenanceCommand -t Compact,Expire

type OperationArgs struct {
	Operation    *pb.Operation
	Overlay      *model.Overlay
	Identity     catalog.Identity
	Registration model.Registration
	Sets         model.EffectiveSets
}

type OperationResult struct {
	Changes immutable.Slice[model.StagedTable]
	Results immutable.Slice[model.Batch]
}

type Executor interface {
	Run(context.Context, OperationArgs) (OperationResult, error)
}

type Limits struct {
	Operations   int
	RequestBytes int64
	ResultRows   int
	ResultBytes  int64
	StagingBytes int64
	Deadline     time.Duration
}

type NewArgs struct {
	Catalog           catalog.Repository
	Cluster           *cluster.Manager
	Policy            *authorize.Policy
	Integrity         *integrity.Validator
	Executor          Executor
	ResolutionTimeout time.Duration
	Limits            Limits
	// TemporaryTotalBytes and TemporaryHeadroomBytes are the shared disposable-root total and headroom policy given to
	// every disposable-storage owner, not per-owner partitions. Passing them neither enforces them nor implies a shared
	// reservation ledger.
	TemporaryTotalBytes    int64
	TemporaryHeadroomBytes int64
}

// validate checks required dependencies and intrinsic capacity; it establishes no storage or cluster authority.
func (a NewArgs) validate() error {
	if required.Missing(a.Catalog) || a.Cluster == nil || a.Policy == nil || a.Integrity == nil || required.Missing(a.Executor) {
		return errors.New("transaction coordinator requires catalog, cluster, policy, integrity and executor")
	}
	l := a.Limits
	if a.ResolutionTimeout <= 0 || l.Operations <= 0 || l.RequestBytes <= 0 || l.ResultRows <= 0 ||
		l.ResultBytes <= 0 || l.StagingBytes <= 0 || l.Deadline <= 0 {
		return errors.New("transaction coordinator limits and timeouts must be positive")
	}
	if a.TemporaryHeadroomBytes <= 0 || a.TemporaryHeadroomBytes >= a.TemporaryTotalBytes ||
		l.StagingBytes > a.TemporaryTotalBytes-a.TemporaryHeadroomBytes {
		return errors.New("transaction staging exceeds usable temporary capacity or headroom is invalid")
	}
	return nil
}

// Coordinator borrows its dependencies. Copies share admission and shutdown. Its zero value admits no work.
type Coordinator struct {
	args NewArgs
	life *admission.Gate
}

// gate gives an unconstructed coordinator the same refusal as a zero admission gate.
func (c *Coordinator) gate() *admission.Gate {
	if c == nil {
		return nil
	}
	return c.life
}

// New checks local configuration and opens admission without initiating I/O or establishing authority to write.
func New(ctx context.Context, args NewArgs) (*Coordinator, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if err := args.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return &Coordinator{args: args, life: admission.New()}, nil
}

// FreezeRequest binds the wire request to the transport principal and checks the incoming operation and byte limits
// before cloning. Shutdown cancels and joins preparation. A frozen request is not admitted for execution: [Coordinator.Execute]
// checks admission again, including if shutdown began between the two calls.
func (c *Coordinator) FreezeRequest(ctx context.Context, wire *pb.ExecuteTransactionRequest) (model.Request, error) {
	ctx, leave, err := c.gate().Enter(ctx)
	if err != nil {
		return model.Request{}, err
	}
	defer leave()
	principal, err := auth.Principal(ctx)
	if err != nil {
		return model.Request{}, err
	}
	return model.FreezeBoundedRequest(ctx, principal, wire, c.args.Limits.Operations, c.args.Limits.RequestBytes)
}

// Execute checks local operation and byte ceilings, then replays an exact durable command with fresh authentication
// under the configured call limit. A missing identity refuses new execution; it does not establish noncommit.
func (c *Coordinator) Execute(ctx context.Context, cred auth.Credential, request model.Request) (model.Receipt, error) {
	ctx, leave, err := c.gate().Enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	if err := request.CheckLimits(ctx, c.args.Limits.Operations, c.args.Limits.RequestBytes); err != nil {
		return model.Receipt{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, c.args.Limits.Deadline)
	defer cancel()
	cmd, err := model.FreezeExecute(ctx, request)
	if err != nil {
		return model.Receipt{}, err
	}
	return c.replay(ctx, cred, cmd)
}

// replay preserves the catalog's receipt and error. A clean miss never starts new work; if the call ended
// during the lookup, cancellation takes precedence over the local unsupported-execution refusal.
func (c *Coordinator) replay(ctx context.Context, cred auth.Credential, cmd model.FrozenCommand) (model.Receipt, error) {
	receipt, found, err := c.args.Catalog.Replay(ctx, cred, cmd)
	if err != nil || found {
		return receipt, err
	}
	if err := ctx.Err(); err != nil {
		return model.Receipt{}, err
	}
	return model.Receipt{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("new transaction execution is not implemented"), errors.ErrPermanent))
}

// Lookup returns a transaction's durable outcome by its idempotency key. The catalog authenticates the fresh
// credential and authorizes the lookup; it never initiates execution. The catalog receives the earlier of the
// caller's deadline and the configured resolution deadline. A timeout does not discard an accompanying receipt
// or prove noncommit; Lookup joins the call even if the provider is slow to observe cancellation.
func (c *Coordinator) Lookup(ctx context.Context, args catalog.LookupArgs) (model.Receipt, error) {
	ctx, leave, err := c.gate().Enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	call, cancel := context.WithTimeout(ctx, c.args.ResolutionTimeout)
	defer cancel()
	return c.args.Catalog.Lookup(call, args)
}

// Resolve makes one catalog observation under the shorter of the caller's deadline and the resolution timeout.
// It returns the catalog's exact outcome and error, including indeterminate evidence on timeout or shutdown.
func (c *Coordinator) Resolve(ctx context.Context, id model.TransactionID) (model.TransactionResult, error) {
	ctx, leave, err := c.gate().Enter(ctx)
	if err != nil {
		return model.TransactionResult{}, err
	}
	defer leave()
	call, cancel := context.WithTimeout(ctx, c.args.ResolutionTimeout)
	defer cancel()
	return c.args.Catalog.ResolveTransaction(call, id)
}

// ReplaceGrants replays an exact bounded command for the context principal under fresh catalog authentication.
// The application checks administrator status before dispatch. This method never publishes a grant change.
func (c *Coordinator) ReplaceGrants(ctx context.Context, cred auth.Credential, request *admin.ReplaceGrantsRequest) (model.Receipt, error) {
	ctx, leave, err := c.gate().Enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	ctx, cancel := context.WithTimeout(ctx, c.args.Limits.Deadline)
	defer cancel()
	p, err := auth.Principal(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	cmd, err := model.FreezeBoundedGrants(ctx, p, request, c.args.Limits.RequestBytes)
	if err != nil {
		return model.Receipt{}, err
	}
	return c.replay(ctx, cred, cmd)
}

// Compact names a table for an explicit compaction request. It conveys no publication authority.
type Compact struct {
	// Table identifies the target table.
	Table model.TableID
}

// Expire names a table and the native snapshot IDs the caller additionally wants to retain.
type Expire struct {
	// Table identifies the target table.
	Table model.TableID
	// Retain names 1 through 4096 distinct positive snapshot IDs, in any order. It does not replace the table's
	// age, ancestry or reference retention rules.
	Retain immutable.Slice[int64]
}

// Maintain validates the command's table and, for expiration, its explicit retain set. It refuses more than
// 4096 IDs before copying them, matching the largest supported snapshot inventory. A valid command returns
// UnsupportedOperation without consulting any provider, checking snapshot existence or issuing a receipt.
func (c *Coordinator) Maintain(ctx context.Context, command MaintenanceCommand) (model.Receipt, error) {
	ctx, leave, err := c.gate().Enter(ctx)
	if err != nil {
		return model.Receipt{}, err
	}
	defer leave()
	switch command.Type() {
	case MaintenanceCommandTypeCompact:
		_, err = model.NewCompact(ctx, command.Compact().Table)
	case MaintenanceCommandTypeExpire:
		expire := command.Expire()
		if expire.Retain.Len() > model.MaxExpirationSnapshots {
			return model.Receipt{}, errors.E(ctx, errors.CatResource, errors.TypeResourceExhausted,
				errors.Join(errors.New("expiration retain set exceeds the supported snapshot inventory"), errors.ErrPermanent))
		}
		_, err = model.NewExpire(ctx, expire.Table, expire.Retain.Copy())
	default:
		return model.Receipt{}, errors.ErrInvalidArgument(ctx, errors.New("maintenance requires a command"))
	}
	if err != nil {
		return model.Receipt{}, err
	}
	if err := ctx.Err(); err != nil {
		return model.Receipt{}, err
	}
	return model.Receipt{}, errors.E(ctx, errors.CatRequest, errors.TypeUnsupportedOperation,
		errors.Join(errors.New("maintenance publication is not implemented"), errors.ErrPermanent))
}

// Shutdown permanently stops admission, cancels and joins admitted calls, and leaves each dependency caller-owned.
// A caller that stops waiting can join again later. Shutdown neither resolves nor aborts a pending transaction.
func (c *Coordinator) Shutdown(ctx context.Context) error { return c.gate().Close(ctx) }
