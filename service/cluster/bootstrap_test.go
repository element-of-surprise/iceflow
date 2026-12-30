package cluster

import (
	"slices"
	"testing"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/lni/dragonboat/v3"
)

// voterA, voterB, voterC and voterD are signed bootstrap voters of the fake catalog's answers, which differ from each
// other in every field. voterD is in no answer's set unless a test adds it.
var (
	voterA = catalog.BootstrapMember{
		Node: "node-a", Incarnation: "0000000a-0000-4000-8000-000000000000", ReplicaID: 1, Endpoint: "node-a:7000",
		RaftEndpoint: "node-a:7001", Weight: 1,
	}
	voterB = catalog.BootstrapMember{
		Node: "node-b", Incarnation: "0000000b-0000-4000-8000-000000000000", ReplicaID: 2, Endpoint: "node-b:7000",
		RaftEndpoint: "node-b:7001", Weight: 2,
	}
	voterC = catalog.BootstrapMember{
		Node: "node-c", Incarnation: "0000000c-0000-4000-8000-000000000000", ReplicaID: 3, Endpoint: "node-c:7000",
		RaftEndpoint: "node-c:7001", Weight: 3,
	}
	voterD = catalog.BootstrapMember{
		Node: "node-d", Incarnation: "0000000d-0000-4000-8000-000000000000", ReplicaID: 4, Endpoint: "node-d:7000",
		RaftEndpoint: "node-d:7001", Weight: 4,
	}
)

// votersFailure is the error a [fakeVoters] answer fails a catalog observation with.
var votersFailure = errors.New("the catalog's activation members check failed")

// signedSet is the result type of [bootstrapCatalog.CheckActivationMembers], named to keep its test implementations'
// declarations short.
type signedSet = immutable.Slice[catalog.BootstrapMember]

// TestNewBootstrapChecker constructs [bootstrapChecker]s of valid and invalid [bootstrapArgs] and checks that
// construction neither observes the catalog nor reads the membership.
func TestNewBootstrapChecker(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name     string
		expected catalog.ActivationArgs
		local    catalog.BootstrapMember
		// noCatalog and noMembership leave out the catalog and the membership reader.
		noCatalog    bool
		nilCatalog   bool
		noMembership bool
		editReader   func(*membershipReader)
		wantErr      bool
	}{
		{name: "Success: an expected activation, a configured local voter and both dependencies", expected: expecting(s0), local: voterB},
		{
			name:     "Success: an all-zero proof digest is a digest, not absence",
			expected: edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Proof.Digest = model.Digest{} }),
			local:    voterB,
		},
		{
			name:     "Error: the nil generation",
			expected: edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Generation = model.GenerationID{} }),
			local:    voterB,
			wantErr:  true,
		},
		{
			name:     "Error: the nil activation snapshot",
			expected: edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Snapshot = model.SnapshotID{} }),
			local:    voterB,
			wantErr:  true,
		},
		{
			name:     "Error: a generation record without a location",
			expected: edit(expecting(s0), func(a *catalog.ActivationArgs) { a.Proof.Location = "" }),
			local:    voterB,
			wantErr:  true,
		},
		{
			name:     "Error: a local voter without a node ID",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.Node = "" }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter's incarnation in uppercase is not canonical",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.Incarnation = "0000000B-0000-4000-8000-000000000000" }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter with replica ID zero",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.ReplicaID = 0 }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter without an endpoint",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.Endpoint = "" }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter without a Raft endpoint",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.RaftEndpoint = "" }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter with zero placement weight",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.Weight = 0 }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter's node ID that is not UTF-8",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.Node = "node-\xff" }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter's endpoint that is not UTF-8",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.Endpoint = "node-b:\xff" }),
			wantErr:  true,
		},
		{
			name:     "Error: a local voter's Raft endpoint that is not UTF-8",
			expected: expecting(s0),
			local:    edit(voterB, func(v *catalog.BootstrapMember) { v.RaftEndpoint = "node-b:\xff" }),
			wantErr:  true,
		},
		{name: "Error: no catalog", expected: expecting(s0), local: voterB, noCatalog: true, wantErr: true},
		{name: "Error: typed nil catalog", expected: expecting(s0), local: voterB, nilCatalog: true, wantErr: true},
		{name: "Error: no membership reader", expected: expecting(s0), local: voterB, noMembership: true, wantErr: true},
		{name: "Error: membership reader with a typed nil host", expected: expecting(s0), local: voterB,
			editReader: func(r *membershipReader) { r.host = (*fakeMembershipHost)(nil) }, wantErr: true},
		{name: "Error: membership reader without a shard", expected: expecting(s0), local: voterB,
			editReader: func(r *membershipReader) { r.shard = 0 }, wantErr: true},
	}
	for _, test := range tests {
		h := &fakeMembershipHost{}
		f := &fakeVoters{host: h}
		args := bootstrapArgs{Expected: test.expected, Local: test.local, Catalog: f, Membership: membershipReaderOf(t, h)}
		if test.noCatalog {
			args.Catalog = nil
		} else if test.nilCatalog {
			args.Catalog = (*catalog.Store)(nil)
		}
		if test.noMembership {
			args.Membership = nil
		}
		if test.editReader != nil {
			test.editReader(args.Membership)
		}
		c, err := newBootstrapChecker(t.Context(), args)
		switch {
		case (err != nil) != test.wantErr:
			t.Errorf("TestNewBootstrapChecker(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		case (c == nil) != test.wantErr:
			t.Errorf("TestNewBootstrapChecker(%s): got checker %+v with err %v", test.name, c, err)
		}
		if len(f.asked) != 0 || h.calls != 0 {
			t.Errorf("TestNewBootstrapChecker(%s): made %d observations and %d reads, want none", test.name, len(f.asked), h.calls)
		}
	}
}

// TestBootstrapCheck checks a [bootstrapChecker] over a [fakeVoters] catalog and the real [membershipReader] through a
// [fakeMembershipHost]. Each error case changes one input of the three-voter success case: the configured local voter,
// one of the catalog's answers, the host's answer or the call's context. It checks whether the check errs, how many of
// its requests are made and in which order, that every request carries the caller's own context, that the read is of
// the reader's shard and that every observation asks for exactly the expected activation. A successfully returned
// observation that arrives under cancellation must not be interpreted as a permanent configuration mismatch.
func TestBootstrapCheck(t *testing.T) {
	t.Parallel()

	expected := expecting(s0)
	three := []catalog.BootstrapMember{voterA, voterB, voterC}
	sameNode := []catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.Node = voterA.Node })}
	sameProcess := []catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.Incarnation = voterA.Incarnation })}
	sameClient := []catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.Endpoint = voterA.Endpoint })}
	sameRaft := []catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.RaftEndpoint = voterA.RaftEndpoint })}
	noWeight := []catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.Weight = 0 })}
	badIncarnation := []catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.Incarnation = "not-a-uuid" })}
	tests := []struct {
		name string
		// local is the configured local voter.
		local catalog.BootstrapMember
		// answers are the catalog's answers to the check's observations in order.
		answers []voterAnswer
		// shard is the host's membership, and readErr its error.
		shard   *dragonboat.Membership
		readErr error
		// call is how the test calls the check. cancelAt, when positive, numbers the observation as whose answer arrives
		// the caller cancels.
		call     call
		cancelAt int
		// calls is how many of the check's requests are made, in this order: the first observation, the membership read
		// and the second observation.
		calls   int
		wantErr bool
	}{
		{
			name:    "Success: the local voter is the one signed voter and the shard's one voter at a zero configuration change ID",
			local:   voterA,
			answers: answeringVoters([]catalog.BootstrapMember{voterA}, []catalog.BootstrapMember{voterA}),
			shard:   &dragonboat.Membership{Nodes: addressesOf(voterA)},
			calls:   3,
		},
		{
			name:    "Success: three signed voters are exactly the shard's voters",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
		},
		{
			name:  "Success: each observation lists the signed voters in another order",
			local: voterB,
			answers: answeringVoters(
				[]catalog.BootstrapMember{voterC, voterA, voterB}, []catalog.BootstrapMember{voterB, voterC, voterA},
			),
			shard: &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls: 3,
		},
		{
			name:    "Success: allocated empty observer, witness and removal maps hold no replica",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard: &dragonboat.Membership{
				ConfigChangeID: 7, Nodes: addressesOf(three...), Observers: map[uint64]string{}, Witnesses: map[uint64]string{},
				Removed: map[uint64]struct{}{},
			},
			calls: 3,
		},
		{
			name:    "Error: a configured local voter with another node ID",
			local:   edit(voterB, func(v *catalog.BootstrapMember) { v.Node = "node-x" }),
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a configured local voter with another incarnation",
			local:   edit(voterB, func(v *catalog.BootstrapMember) { v.Incarnation = "0000000f-0000-4000-8000-000000000000" }),
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a configured local voter with a replica ID no voter has",
			local:   edit(voterB, func(v *catalog.BootstrapMember) { v.ReplicaID = 9 }),
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a configured local voter with another endpoint",
			local:   edit(voterB, func(v *catalog.BootstrapMember) { v.Endpoint = "node-b:7100" }),
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a configured local voter with another Raft endpoint",
			local:   edit(voterB, func(v *catalog.BootstrapMember) { v.RaftEndpoint = "node-b:7101" }),
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a configured local voter with another placement weight",
			local:   edit(voterB, func(v *catalog.BootstrapMember) { v.Weight = 9 }),
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: the first observation's failure",
			local:   voterB,
			answers: []voterAnswer{{err: votersFailure}, {voters: three}},
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: the first observation's failure beside its voters",
			local:   voterB,
			answers: []voterAnswer{{voters: three, err: votersFailure}, {voters: three}},
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: an empty first set",
			local:   voterB,
			answers: answeringVoters(nil, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:  "Error: a first set with replica ID zero",
			local: voterB,
			answers: answeringVoters(
				[]catalog.BootstrapMember{voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.ReplicaID = 0 })}, three,
			),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name:    "Error: a first set that repeats a voter is not collapsed",
			local:   voterB,
			answers: answeringVoters([]catalog.BootstrapMember{voterA, voterB, voterB, voterC}, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   1,
			wantErr: true,
		},
		{
			name: "Error: agreement cannot validate a weightless remote voter", local: voterB, answers: answeringVoters(noWeight, noWeight),
			shard: &dragonboat.Membership{Nodes: addressesOf(noWeight...)}, calls: 1, wantErr: true,
		},
		{
			name: "Error: agreement cannot validate a malformed remote incarnation", local: voterB, answers: answeringVoters(badIncarnation, badIncarnation),
			shard: &dragonboat.Membership{Nodes: addressesOf(badIncarnation...)}, calls: 1, wantErr: true,
		},
		{
			name: "Error: two replica IDs share one signed node", local: voterB, answers: answeringVoters(sameNode, sameNode),
			shard: &dragonboat.Membership{Nodes: addressesOf(sameNode...)}, calls: 1, wantErr: true,
		},
		{
			name: "Error: two replica IDs share one signed incarnation", local: voterB, answers: answeringVoters(sameProcess, sameProcess),
			shard: &dragonboat.Membership{Nodes: addressesOf(sameProcess...)}, calls: 1, wantErr: true,
		},
		{
			name: "Error: two replica IDs share one signed client endpoint", local: voterB, answers: answeringVoters(sameClient, sameClient),
			shard: &dragonboat.Membership{Nodes: addressesOf(sameClient...)}, calls: 1, wantErr: true,
		},
		{
			name: "Error: two replica IDs share one signed Raft endpoint", local: voterB, answers: answeringVoters(sameRaft, sameRaft),
			shard: &dragonboat.Membership{Nodes: addressesOf(sameRaft...)}, calls: 1, wantErr: true,
		},
		{
			name:    "Error: the shard is missing a signed voter",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(voterA, voterB)},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: the shard has a voter that is not signed",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(voterA, voterB, voterC, voterD)},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: the shard reports as many voters with a signed voter's Raft address under an unsigned replica ID",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard: &dragonboat.Membership{
				ConfigChangeID: 7,
				Nodes:          addressesOf(voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.ReplicaID = 9 })),
			},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: a shard voter's Raft address in another letter case is not normalized",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard: &dragonboat.Membership{
				ConfigChangeID: 7,
				Nodes:          addressesOf(voterA, edit(voterB, func(v *catalog.BootstrapMember) { v.RaftEndpoint = "NODE-B:7001" }), voterC),
			},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: the shard has an observer",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...), Observers: addressesOf(voterD)},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: the shard has a witness",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...), Witnesses: addressesOf(voterD)},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: the shard has a removed replica",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...), Removed: map[uint64]struct{}{4: {}}},
			calls:   2,
			wantErr: true,
		},
		{
			name:    "Error: the membership read's failure",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			readErr: dragonboat.ErrClusterNotReady,
			calls:   2,
			wantErr: true,
		},
		{name: "Error: no membership", local: voterB, answers: answeringVoters(three, three), calls: 2, wantErr: true},
		{
			name:    "Error: the second observation's failure",
			local:   voterB,
			answers: []voterAnswer{{voters: three}, {err: votersFailure}},
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:  "Error: the second observation changes another voter's placement weight",
			local: voterB,
			answers: answeringVoters(three, []catalog.BootstrapMember{
				voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.Weight = 30 }),
			}),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:  "Error: the second observation changes the local voter's incarnation",
			local: voterB,
			answers: answeringVoters(three, []catalog.BootstrapMember{
				voterA, edit(voterB, func(v *catalog.BootstrapMember) { v.Incarnation = "0000000f-0000-4000-8000-000000000000" }), voterC,
			}),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:  "Error: the second observation changes a voter's Raft endpoint the read matched",
			local: voterB,
			answers: answeringVoters(three, []catalog.BootstrapMember{
				voterA, voterB, edit(voterC, func(v *catalog.BootstrapMember) { v.RaftEndpoint = "node-c:7101" }),
			}),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:    "Error: the second observation is missing a voter",
			local:   voterB,
			answers: answeringVoters(three, []catalog.BootstrapMember{voterA, voterB}),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:    "Error: the second observation adds a voter",
			local:   voterB,
			answers: answeringVoters(three, []catalog.BootstrapMember{voterA, voterB, voterC, voterD}),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:    "Error: a second set that repeats a voter is not collapsed",
			local:   voterB,
			answers: answeringVoters(three, []catalog.BootstrapMember{voterA, voterB, voterB, voterC}),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			calls:   3,
			wantErr: true,
		},
		{
			name:    "Error: a call without a deadline makes no request",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			call:    undated,
			wantErr: true,
		},
		{
			name:    "Error: a canceled call makes no request",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			call:    canceled,
			wantErr: true,
		},
		{
			name:    "Error: a call whose deadline passed makes no request",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			call:    expired,
			wantErr: true,
		},
		{
			name:     "Error: cancellation discards the first signed set before inspecting local membership",
			local:    voterB,
			answers:  answeringVoters([]catalog.BootstrapMember{voterA}, three),
			shard:    &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			cancelAt: 1,
			calls:    1,
			wantErr:  true,
		},
		{
			name:    "Error: cancellation discards the shard answer before comparing its voters",
			local:   voterB,
			answers: answeringVoters(three, three),
			shard:   &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(voterC)},
			call:    canceling,
			calls:   2,
			wantErr: true,
		},
		{
			name:     "Error: cancellation discards the second signed set before indexing duplicate replicas",
			local:    voterB,
			answers:  answeringVoters(three, []catalog.BootstrapMember{voterA, voterA}),
			shard:    &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)},
			cancelAt: 2,
			calls:    3,
			wantErr:  true,
		},
	}
	for _, test := range tests {
		h := &fakeMembershipHost{reply: test.shard, err: test.readErr}
		ctx, cancel := contextOf(t, test.call)
		if test.call == canceling {
			h.cancel = cancel
		}
		f := &fakeVoters{answers: test.answers, host: h, cancelAt: test.cancelAt, cancel: cancel}
		c := bootstrapCheckerOf(t, bootstrapArgs{Expected: expected, Local: test.local, Catalog: f, Membership: membershipReaderOf(t, h)})

		err := c.check(ctx)
		cancel()
		if (test.cancelAt != 0 || test.call == canceling) && !errors.Is(err, context.Canceled) {
			t.Errorf("%s: discarded observation must report cancellation rather than a configuration failure, got %v", test.name, err)
		}
		if (err != nil) != test.wantErr {
			t.Errorf("TestBootstrapCheck(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		// Of calls requests, (calls+1)/2 are observations and calls/2 the read, which follows the first observation and
		// precedes the second.
		if want := []int{0, 1}[:(test.calls+1)/2]; !slices.Equal(f.reads, want) || h.calls != test.calls/2 {
			t.Errorf("TestBootstrapCheck(%s): made observations after %v reads and %d reads in all, want after %v and %d", test.name,
				f.reads, h.calls, want, test.calls/2)
		}
		for i := range f.asked {
			if f.ctxs[i] != ctx || f.asked[i] != expected {
				t.Errorf("TestBootstrapCheck(%s): observation %d asked for %+v, with the caller's context %t, want %+v with it", test.name,
					i+1, f.asked[i], f.ctxs[i] == ctx, expected)
			}
		}
		if h.calls != 0 && (h.ctx != ctx || h.shard != hostShard) {
			t.Errorf("TestBootstrapCheck(%s): read shard %d, with the caller's context %t, want shard %d with it", test.name, h.shard,
				h.ctx == ctx, hostShard)
		}
	}
}

// TestBootstrapCheckFresh checks one [bootstrapChecker] in turn over one [fakeVoters] catalog and the real
// [membershipReader] through one [fakeMembershipHost], whose answer each step sets: the exact shard succeeds, a shard
// with an observer fails and the exact shard succeeds again. Each check makes its own observations and read, so
// neither an earlier success nor an earlier failure is kept.
func TestBootstrapCheckFresh(t *testing.T) {
	t.Parallel()

	three := []catalog.BootstrapMember{voterA, voterB, voterC}
	exact := &dragonboat.Membership{ConfigChangeID: 7, Nodes: addressesOf(three...)}
	h := &fakeMembershipHost{}
	f := &fakeVoters{answers: answeringVoters(three, three, three, three, three), host: h}
	c := bootstrapCheckerOf(t, bootstrapArgs{Expected: expecting(s0), Local: voterB, Catalog: f, Membership: membershipReaderOf(t, h)})

	// The steps run in order on the one checker. reads is how many reads the host had received at each of the
	// catalog's observations, in all steps so far.
	tests := []struct {
		name    string
		shard   *dragonboat.Membership
		reads   []int
		wantErr bool
	}{
		{name: "Success: the exact shard", shard: exact, reads: []int{0, 1}},
		{
			name:    "Error: the shard with an observer",
			shard:   &dragonboat.Membership{ConfigChangeID: 8, Nodes: addressesOf(three...), Observers: addressesOf(voterD)},
			reads:   []int{0, 1, 1},
			wantErr: true,
		},
		{name: "Success: the exact shard again", shard: exact, reads: []int{0, 1, 1, 2, 3}},
	}
	for _, test := range tests {
		h.reply = test.shard
		ctx, cancel := contextOf(t, dated)
		err := c.check(ctx)
		cancel()
		if (err != nil) != test.wantErr {
			t.Errorf("TestBootstrapCheckFresh(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if !slices.Equal(f.reads, test.reads) {
			t.Errorf("TestBootstrapCheckFresh(%s): made observations after %v reads, want after %v", test.name, f.reads, test.reads)
		}
	}
}

// bootstrapCheckerOf returns a [bootstrapChecker] of args.
func bootstrapCheckerOf(t *testing.T, args bootstrapArgs) *bootstrapChecker {
	t.Helper()
	c, err := newBootstrapChecker(t.Context(), args)
	if err != nil {
		t.Fatalf("newBootstrapChecker: %v", err)
	}
	return c
}

// addressesOf returns a new map of each of voters' replica IDs to its Raft endpoint, as a membership reports a role's
// replicas.
func addressesOf(voters ...catalog.BootstrapMember) map[uint64]string {
	m := make(map[uint64]string, len(voters))
	for _, v := range voters {
		m[v.ReplicaID] = v.RaftEndpoint
	}
	return m
}

// voterAnswer is one answer of a [fakeVoters]: the voters it returns and its error, which may accompany them.
type voterAnswer struct {
	voters []catalog.BootstrapMember
	err    error
}

// answeringVoters returns [fakeVoters] answers that return sets of voters in turn without an error.
func answeringVoters(sets ...[]catalog.BootstrapMember) []voterAnswer {
	answers := make([]voterAnswer, 0, len(sets))
	for _, s := range sets {
		answers = append(answers, voterAnswer{voters: s})
	}
	return answers
}

// fakeVoters is a [bootstrapCatalog] whose nth [fakeVoters.CheckActivationMembers] records its context, its args and
// how many reads host had then received, and returns a new immutable slice of its nth answer's voters with that
// answer's error, whatever its context; a call past its last answer fails. Once the call numbered cancelAt answers, it
// calls cancel, as a caller canceling just as that answer arrives. It holds no catalog state, reads no catalog and
// verifies nothing, so it stands for the catalog's answers, not for [catalog.Store.CheckActivationMembers]'s checks.
// It is not safe for concurrent use.
type fakeVoters struct {
	answers  []voterAnswer
	host     *fakeMembershipHost
	cancelAt int
	cancel   context.CancelFunc

	// ctxs and asked are each call's context and args, and reads how many reads host had received when it was made.
	ctxs  []context.Context
	asked []catalog.ActivationArgs
	reads []int
}

// CheckActivationMembers implements [bootstrapCatalog].
func (f *fakeVoters) CheckActivationMembers(ctx context.Context, args catalog.ActivationArgs) (signedSet, error) {
	f.ctxs, f.asked, f.reads = append(f.ctxs, ctx), append(f.asked, args), append(f.reads, f.host.calls)
	n := len(f.asked)
	if n == f.cancelAt {
		f.cancel()
	}
	if n > len(f.answers) {
		return signedSet{}, errors.New("fakeVoters: no answer is left")
	}
	return immutable.NewSlice(slices.Clone(f.answers[n-1].voters)), f.answers[n-1].err
}
