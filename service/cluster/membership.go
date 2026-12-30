package cluster

import (
	"maps"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/required"
	"github.com/lni/dragonboat/v3"
)

// membershipHost is the part of a Dragonboat NodeHost that membershipReader calls, with the pinned method's exact
// signature.
type membershipHost interface {
	// SyncGetClusterMembership returns the membership of shard from one linearizable read made with ctx, which must
	// have a deadline, as [dragonboat.NodeHost.SyncGetClusterMembership] does. The membership it returns must not
	// change while its caller copies it.
	SyncGetClusterMembership(ctx context.Context, shard uint64) (*dragonboat.Membership, error)
}

// The pinned NodeHost's own method is the one a membershipReader calls.
var _ membershipHost = (*dragonboat.NodeHost)(nil)

// membershipReader linearizably reads the Raft membership of one shard through a host it does not own: it neither
// starts, stops, joins nor configures the host or its shard, changes no membership and needs no closing. It holds only
// that host and its immutable routing and keeps no answer, so it may be used concurrently when its host may; each read
// makes at most one request and is never retried, coalesced or answered from a cache.
//
// A read is an observation, not authority. The shard is routing: the reader has no generation, deployment, node name
// or process incarnation to verify, and an answer shows none of them, nor that any replica is the leader, alive,
// caught up or authorized. The answer's ConfigChangeID is a Raft log index, not an Iceflow epoch or lease, and its
// entries are the SDK's report, which the reader neither validates nor interprets: it parses no address, counts no
// quorum and treats no removal as live. An answer may be stale at once, and it never permits reconstructing a lost
// quorum or an old generation. Nothing outside tests constructs a reader.
type membershipReader struct {
	// host serves the reads; the reader's caller owns it.
	host membershipHost
	// shard is the positive ID of the shard whose membership the reader reads.
	shard uint64
}

// newMembershipReader returns a reader of shard, which must be positive, through host, which must not be nil. It makes
// no call to host and owns no resource. Either invalid argument is a permanent InvalidArgument error.
func newMembershipReader(ctx context.Context, host membershipHost, shard uint64) (*membershipReader, error) {
	r := &membershipReader{host: host, shard: shard}
	if err := r.validate(); err != nil {
		return nil, errors.ErrInvalidArgument(ctx, err)
	}
	return r, nil
}

// validate checks that the reader has a host and a positive shard without querying the host.
func (r *membershipReader) validate() error {
	switch {
	case r == nil || required.Missing(r.host):
		return errors.New("membership reader has no host")
	case r.shard == 0:
		return errors.New("membership reader's shard is zero")
	}
	return nil
}

// read returns the shard's membership from one linearizable read: exactly one SyncGetClusterMembership of the reader's
// shard with ctx unchanged, made only once ctx passes [preflight], so ctx must have a deadline and not be done.
//
// A membership the host returns without an error is the observation even if ctx is done by then; that is not
// permission to act on it after cancellation. read returns a new [dragonboat.Membership] with the host's
// ConfigChangeID and copies of its Nodes, Observers, Witnesses and Removed maps, each nil exactly when the host's is.
// The answer is the caller's alone to change: it shares nothing with the host's membership, which read never changes,
// or with another read's answer, even when the host answers every read with the same membership. The host must not
// change its membership during the call.
//
// An error from the host is a failure whatever membership accompanies it, classified by [raftError]; a nil membership
// without an error is a permanent Internal error from [protocolError]. On any error read returns a nil membership.
func (r *membershipReader) read(ctx context.Context) (*dragonboat.Membership, error) {
	if err := preflight(ctx); err != nil {
		return nil, err
	}
	v, err := r.host.SyncGetClusterMembership(ctx, r.shard)
	if err != nil {
		return nil, raftError(ctx, "membership read", err)
	}
	if v == nil {
		return nil, protocolError(ctx, "ownership membership read returned no membership and no error")
	}
	m := *v
	m.Nodes = maps.Clone(v.Nodes)
	m.Observers = maps.Clone(v.Observers)
	m.Witnesses = maps.Clone(v.Witnesses)
	m.Removed = maps.Clone(v.Removed)
	return &m, nil
}
