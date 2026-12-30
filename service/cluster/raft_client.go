package cluster

import (
	"fmt"
	"slices"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/lni/dragonboat/v3"
	"github.com/lni/dragonboat/v3/client"
	sm "github.com/lni/dragonboat/v3/statemachine"
)

// raftHost is the part of a Dragonboat NodeHost that raftClient calls, with the pinned methods' exact signatures.
type raftHost interface {
	GetNoOPSession(shard uint64) *client.Session
	SyncPropose(ctx context.Context, session *client.Session, cmd []byte) (sm.Result, error)
	SyncRead(ctx context.Context, shard uint64, query any) (any, error)
}

var _ raftHost = (*dragonboat.NodeHost)(nil)

// raftClient proposes encoded ownership [github.com/element-of-surprise/iceflow/proto/raft.Command] values to, and
// linearizably reads the complete state of, one generation's ownership shard through a host it does not own: it neither
// starts, stops nor configures the host or its shard, and needs no closing. It holds only that host and its immutable
// routing, so it may be used concurrently; each call makes at most one request, owns its command and image, and is
// never retried, coalesced or answered from a cache or a local [stateMachine.Lookup].
//
// The shard and generation are routing, not authority. Neither a committed
// [github.com/element-of-surprise/iceflow/proto/raft.Command] nor a read grants a publication or write permit, and the
// client does not establish the provenance a [github.com/element-of-surprise/iceflow/proto/raft.Command]'s evidence
// must have: its caller does. Its only callers are the private ownership [publisher], the private [activator], which
// reads the state and proposes at most one ActivateGeneration, and the private [admitter], which reads the state and
// proposes nothing; nothing outside tests constructs any of them, so no production ownership is activated and no
// production write is admitted.
type raftClient struct {
	host       raftHost
	shard      uint64
	generation model.GenerationID
}

// newRaftClient returns a client of shard, which must be positive, for generation, which must not be zero, through
// host, which must not be nil. It makes no call to host. Any invalid argument is a permanent InvalidArgument error.
func newRaftClient(ctx context.Context, host raftHost, shard uint64, generation model.GenerationID) (*raftClient, error) {
	c := &raftClient{host: host, shard: shard, generation: generation}
	if err := c.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return c, nil
}

// validate checks the client's host, shard and generation without making a request or establishing authority.
func (c *raftClient) validate() error {
	switch {
	case c == nil || required.Missing(c.host):
		return errors.New("ownership raft client has no host")
	case c.shard == 0:
		return errors.New("ownership raft client's shard is zero")
	case c.generation.IsZero():
		return errors.New("ownership raft client's generation is the nil UUID")
	}
	return nil
}

// propose proposes cmd, an encoded Command of the client's generation, once, and returns the outcome its proposer's
// adapter reported: nil when it applied cmd, or the rejection as resultError restores it, with its classification
// and permanence. It does not retain cmd.
//
// Before any call to the host it refuses a cmd of more than maxRaftBytes, without copying it, and then decodes its
// own copy as the adapter will, so a malformed Command is a permanent InvalidArgument error and one of another
// generation a permanent PreconditionFailed error; this validates the encoding and routing only, not whether the
// adapter will accept the Command. ctx must then have a deadline and not be done, as preflight requires. Only then
// does propose take a no-op session from the host and make exactly one SyncPropose of its copy with ctx unchanged.
//
// A result SyncPropose returns without an error is the outcome even if ctx is done by then. An error is a failure
// whatever result accompanies it, classified by raftError, and never shows that cmd was not applied: it may have
// been, or may yet be. Even a retryable classification is not permission to propose cmd again; the caller must first
// learn the replicated state, as read does.
func (c *raftClient) propose(ctx context.Context, cmd []byte) error {
	if len(cmd) > maxRaftBytes {
		return invalid(ctx, "ownership command is %d bytes, more than %d", len(cmd), maxRaftBytes)
	}
	cmd = slices.Clone(cmd)
	if _, err := decodeCommand(ctx, cmd, c.generation); err != nil {
		return err
	}
	if err := preflight(ctx); err != nil {
		return err
	}
	r, err := c.host.SyncPropose(ctx, c.host.GetNoOPSession(c.shard), cmd)
	if err != nil {
		return raftError(ctx, "proposal", err)
	}
	return resultError(ctx, r)
}

// read returns a new machine holding the complete ownership state, including any pending proposal and the
// revisions, from one linearizable read of the shard: exactly one SyncRead of a stateQuery with ctx unchanged, made
// only once ctx passes preflight. The machine is the caller's alone; it shares nothing with the adapter or another
// read, so the caller may inspect or plan on it, or apply transitions to it, without changing either.
//
// The host's answer must be an immutable.Slice[byte] of at most maxRaftBytes, checked before it is copied, holding a
// valid Snapshot of the client's generation, decoded from the copy by decodeRaftSnapshot; anything else is a
// permanent Internal protocol error. A failed SyncRead is classified by raftError. On any error read returns a nil
// machine. The state is what the shard had applied when the read was served, not a permit: it may change at once.
func (c *raftClient) read(ctx context.Context) (*machine, error) {
	if err := preflight(ctx); err != nil {
		return nil, err
	}
	v, err := c.host.SyncRead(ctx, c.shard, stateQuery{})
	if err != nil {
		return nil, raftError(ctx, "state read", err)
	}
	image, ok := v.(immutable.Slice[byte])
	if !ok {
		return nil, protocolError(ctx, "ownership state read returned a %T, not an immutable.Slice[byte]", v)
	}
	if image.Len() > maxRaftBytes {
		return nil, protocolError(ctx, "ownership state read returned %d bytes, more than %d", image.Len(), maxRaftBytes)
	}
	m, err := decodeRaftSnapshot(ctx, image.Copy(), c.generation)
	if err != nil {
		return nil, protocolError(ctx, "ownership state read returned an invalid snapshot: %w", err)
	}
	return m, nil
}

// observe reads once for a caller-driven ownership decision. Unlike read, it discards a successful response if
// cancellation is observed before handing the state to the caller. A failed read keeps its original error.
func (c *raftClient) observe(ctx context.Context) (*machine, error) {
	m, err := c.read(ctx)
	if err != nil {
		return nil, err
	}
	if err := ctx.Err(); err != nil {
		return nil, contextError(ctx, err)
	}
	return m, nil
}

// preflight checks ctx just before a call to the host. A ctx without a deadline is a permanent InvalidArgument error,
// as Dragonboat refuses to wait without one; the client never supplies a default. A done ctx is the error
// contextError makes of its cause.
func preflight(ctx context.Context) error {
	if _, ok := ctx.Deadline(); !ok {
		return invalid(ctx, "ownership raft call has no deadline")
	}
	if err := ctx.Err(); err != nil {
		return contextError(ctx, err)
	}
	return nil
}

// contextError classifies err, the error of a done context, keeping it as the cause.
func contextError(ctx context.Context, err error) error {
	if errors.Is(err, context.DeadlineExceeded) {
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, err)
	}
	return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, err)
}

// raftError classifies err, the error of a Dragonboat 3.3.8 call made for op with ctx, keeping err as the cause so
// errors.Is still finds Dragonboat's sentinel:
//   - ErrCanceled, which Dragonboat returns only for a canceled ctx, is Canceled, and also context.Canceled.
//   - ErrInvalidDeadline, a deadline that passed before the request was made, ErrTimeoutTooSmall, one too near for
//     Dragonboat to wait on, and ErrTimeout once ctx's deadline has passed are DeadlineExceeded, and also
//     context.DeadlineExceeded.
//   - Any other error Dragonboat's IsTempError reports, including ErrTimeout before ctx's deadline, and
//     ErrClusterNotFound, a shard the host is not running, as while a replica restarts, are a retryable
//     Resource/TemporaryUnavailable error. None is NoRaftQuorum: a timeout or a dropped request does not show that a
//     majority is lost.
//   - Any other error, such as a witness's ErrInvalidOperation or an error a Lookup returned, is a response the client
//     does not know: a permanent Internal error.
//
// No classification says whether a proposal was applied.
func raftError(ctx context.Context, op string, err error) error {
	cause := fmt.Errorf("ownership %s: %w", op, err)
	switch {
	case errors.Is(err, dragonboat.ErrCanceled):
		return errors.E(ctx, errors.CatRequest, errors.TypeCanceled, errors.Join(cause, context.Canceled))
	case errors.Is(err, dragonboat.ErrInvalidDeadline), errors.Is(err, dragonboat.ErrTimeoutTooSmall),
		errors.Is(err, dragonboat.ErrTimeout) && errors.Is(ctx.Err(), context.DeadlineExceeded):
		return errors.E(ctx, errors.CatRequest, errors.TypeDeadlineExceeded, errors.Join(cause, context.DeadlineExceeded))
	case dragonboat.IsTempError(err), errors.Is(err, dragonboat.ErrClusterNotFound):
		return errors.E(ctx, errors.CatResource, errors.TypeTemporaryUnavailable, cause, errors.WithLogLevel(errors.LevelWarn))
	}
	return protocolError(ctx, "ownership %s: unknown response: %w", op, err)
}
