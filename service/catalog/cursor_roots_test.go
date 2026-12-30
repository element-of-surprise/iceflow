package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"os"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// manifestCase is one provider root for TestManifestAllocation: a funded, observed first attempt with an observed
// original reservation, and that attempt's writer manifest. Edits change these values; only then are original and
// roots encoded into the reservation's and manifest's Body, every manifest hashed and put in digest order and any
// intent bound to its manifest's digest and enrolled as the manifest's observed intent.
type manifestCase struct {
	pool     *dispatch.ScopeCells
	first    *dispatch.FirstAttemptBegin
	original *storage.LifetimesRecord // nil keeps the reservation's edited Body.
	manifest *dispatch.CursorRoots
	roots    *storage.RootsRecord
	intent   *storage.IntentRecord // nil enrolls no intent.
}

// TestManifestAllocation checks that restart cannot accept or reconcile a persisted attempt manifest unless it is
// the only manifest bound to its funded, observed first attempt. A read manifest needs an unreserved attempt; a
// writer manifest must name the ticket and transaction of the attempt's observed original reservation, not those of
// a later size-preserving renewal, and keeps them through renewal, termination and clearance. Its enrolled intent
// must be one that original reservation could have issued: its attempt, ticket, holder incarnation as registration
// incarnation and a deadline no later than the hard deadline, which renewal never moves, even within the identity's
// later admitted deadline, after renewal, termination and clearance; a read intent has no reservation to bind. Standalone cursor
// manifests need no allocation. Each refusal is the permanent CorruptMetadata that TestScopeCellsCorruption requires
// of a corrupt root, made before any write or catalog read: errors.FromStatus restores that type and permanence for
// clients deciding not to retry, which an untyped decode failure lacks. The fixture writes no cell, so recovery of
// an accepted attempt manifest stops at its allocation's absent cell, after load has accepted the root.
func TestManifestAllocation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rec, sc := slotIdentity(t)
	tx := rec.TransactionId
	names := newFakeBlob(t, sc.Container, sc.Prefix)
	var source storage.RootsRecord
	var prior storage.LifetimesRecord
	var issued, reading storage.IntentRecord
	for name, m := range map[string]proto.Message{"read-roots.pb": &source, "initial-lifetimes.pb": &prior, "intent.pb": &issued,
		"read-intent.pb": &reading} {
		raw, err := os.ReadFile("testdata/persisted/v1/" + name)
		if err != nil {
			t.Fatal(err)
		}
		if err := proto.Unmarshal(raw, m); err != nil {
			t.Fatal(err)
		}
	}
	prior.Reservation = nil
	ticket := uuid.New().String()
	read := func(c *manifestCase) { c.first.Reservation, c.original, c.manifest.TicketId = nil, nil, "" }
	renew := func(c *manifestCase, id string) {
		next := proto.CloneOf(c.original)
		next.Revision++
		next.Reservation.TicketId, next.Reservation.ExpiresAt = id, timestamppb.New(time.Unix(1500, 0))
		body := chMarshal(t, next)
		if len(body) != len(chMarshal(t, c.original)) {
			t.Fatal("renewal fixture is not size-preserving")
		}
		h, r := sha256.Sum256(body), c.first.Reservation
		r.Renewals = append(r.Renewals, &dispatch.TicketRenewal{OperationId: uuid.New().String(), IfMatch: `"r2"`, GateLeaseId: r.GateLeaseId,
			Body: body, Sha256: h[:], Observed: true})
	}
	terminate := func(c *manifestCase) {
		body := make([]byte, 120)
		h := sha256.Sum256(body)
		c.first.Terminal = &dispatch.AttemptTerminal{OperationId: uuid.New().String(), IfMatch: `"t1"`, Body: body, Sha256: h[:], Observed: true}
	}
	clearance := func(c *manifestCase) {
		r := c.first.Reservation
		r.Clear = &dispatch.RegistryClear{OperationId: uuid.New().String(), IfMatch: `"r3"`, GateLeaseId: r.GateLeaseId,
			Size: int64(len(r.Body)) - 1, Sha256: make([]byte, sha256.Size), Observed: true}
	}
	// writer enrolls the intent that Store.Pin issues under the original reservation with deadline Unix seconds.
	writer := func(c *manifestCase, deadline int64) {
		s := c.original.Reservation
		c.intent = proto.CloneOf(&issued)
		c.intent.EffectiveReads, c.intent.EffectiveWrites, c.intent.DefinitionDigests = nil, nil, nil
		c.intent.TransactionId, c.intent.AttemptId, c.intent.ExecutionMode = s.TransactionId, s.AttemptId, storage.ExecutionMode_EXECUTION_MODE_PUBLICATION
		c.intent.ReservationTicketId, c.intent.RegistrationIncarnation = new(s.TicketId), s.HolderIncarnation
		c.intent.CreatedAt, c.intent.AbsoluteDeadline = timestamppb.New(time.Unix(900, 0)), timestamppb.New(time.Unix(deadline, 0))
	}
	tests := []struct {
		name    string
		edit    func(*manifestCase)
		wantErr bool
	}{
		{"Success: standalone observed manifest without allocation", func(c *manifestCase) {
			read(c)
			c.pool.Allocations, c.manifest.Transaction, c.roots.OutputPrefixes = nil, "", nil
		}, false},
		{"Error: observed attempt manifest without allocation", func(c *manifestCase) {
			read(c)
			c.pool.Allocations = nil
		}, true},
		{"Error: pending attempt manifest with only an identity allocation", func(c *manifestCase) {
			read(c)
			c.pool.Allocations[0] = &dispatch.CellAllocation{Transaction: tx, Capacity: 1024}
			c.manifest.Observed = false
		}, true},
		{"Success: read manifest of an observed first attempt", read, false},
		{"Success: read manifest of a terminal first attempt", func(c *manifestCase) {
			read(c)
			terminate(c)
		}, false},
		{"Error: read manifest of an unobserved first attempt", func(c *manifestCase) {
			read(c)
			c.first.Observed = false
		}, true},
		{"Error: second read manifest of one first attempt", func(c *manifestCase) {
			read(c)
			snap := proto.CloneOf(c.roots.Snapshots[0])
			id := uuid.New().String()
			snap.SnapshotId, snap.Location = id, names.location("catalog/snapshots/"+id+".pb")
			roots := &storage.RootsRecord{FormatVersion: 1, Snapshots: []*storage.SnapshotRef{snap}, OutputPrefixes: c.roots.OutputPrefixes}
			c.pool.CursorRoots = append(c.pool.CursorRoots, &dispatch.CursorRoots{OperationId: uuid.New().String(), Observed: true,
				Transaction: tx, Body: chMarshal(t, roots)})
		}, true},
		{"Success: writer manifest naming its original reservation", func(*manifestCase) {}, false},
		{"Success: writer manifest after a later renewal", func(c *manifestCase) { renew(c, ticket) }, false},
		{"Success: writer manifest after renewal, termination and clearance", func(c *manifestCase) {
			renew(c, ticket)
			terminate(c)
			clearance(c)
		}, false},
		{"Success: writer intent with a deadline before the hard deadline", func(c *manifestCase) { writer(c, 1800) }, false},
		{"Success: writer intent with a deadline equal to the hard deadline", func(c *manifestCase) { writer(c, 2000) }, false},
		{"Success: writer intent after renewal, termination and clearance", func(c *manifestCase) {
			writer(c, 2000)
			renew(c, ticket)
			terminate(c)
			clearance(c)
		}, false},
		{"Success: read intent of an unreserved first attempt", func(c *manifestCase) {
			read(c)
			c.intent = proto.CloneOf(&reading)
			c.intent.TransactionId, c.intent.AttemptId, c.intent.RegistrationIncarnation = tx, 1, uuid.New().String()
			c.intent.CreatedAt, c.intent.AbsoluteDeadline = timestamppb.New(time.Unix(900, 0)), timestamppb.New(time.Unix(3000, 0))
		}, false},
		{"Error: writer intent with a deadline after the hard deadline", func(c *manifestCase) { writer(c, 2001) }, true},
		{"Error: writer intent of another registration incarnation", func(c *manifestCase) {
			writer(c, 1800)
			c.intent.RegistrationIncarnation = uuid.New().String()
		}, true},
		{"Error: writer intent of an original reservation for another attempt", func(c *manifestCase) {
			writer(c, 1800)
			c.original.Reservation.AttemptId = 2
		}, true},
		{"Error: writer intent after the hard deadline after renewal, termination and clearance", func(c *manifestCase) {
			writer(c, 2001)
			renew(c, ticket)
			terminate(c)
			clearance(c)
		}, true},
		{"Error: read manifest of a reserved first attempt", func(c *manifestCase) { c.manifest.TicketId = "" }, true},
		{"Error: writer manifest of an unreserved first attempt", func(c *manifestCase) {
			read(c)
			c.manifest.TicketId = ticket
		}, true},
		{"Error: writer manifest of an unobserved reservation", func(c *manifestCase) { c.first.Reservation.Observed = false }, true},
		{"Error: writer manifest naming another ticket", func(c *manifestCase) { c.manifest.TicketId = uuid.New().String() }, true},
		{"Error: original reservation of another transaction", func(c *manifestCase) {
			c.original.Reservation.TransactionId = fmt.Sprintf("%064x", 1)
		}, true},
		{"Error: only a later renewal names the manifest ticket", func(c *manifestCase) {
			c.original.Reservation.TicketId = uuid.New().String()
			renew(c, ticket)
		}, true},
		{"Error: undecodable original reservation", func(c *manifestCase) {
			r := c.first.Reservation
			r.Body, c.original = protowire.AppendVarint(protowire.AppendTag(r.Body, 1000, protowire.VarintType), 1), nil
		}, true},
	}
	for _, test := range tests {
		c := manifestCase{original: proto.CloneOf(&prior)}
		c.original.Revision++
		c.original.Reservation = &storage.Reservation{TicketId: ticket, HolderIncarnation: uuid.New().String(), LaneLeaseId: uuid.New().String(),
			TransactionId: tx, AttemptId: 1, ExpiresAt: timestamppb.New(time.Unix(1000, 0)), HardDeadline: timestamppb.New(time.Unix(2000, 0))}
		body := make([]byte, 100)
		h := sha256.Sum256(body)
		c.first = &dispatch.FirstAttemptBegin{OperationId: uuid.New().String(), IfMatch: `"e1"`, Body: body, Sha256: h[:], PriorSize: 50,
			PriorSha256: make([]byte, sha256.Size), Observed: true, Reservation: &dispatch.RegistryReservation{OperationId: uuid.New().String(),
				IfMatch: `"r1"`, GateLeaseId: uuid.New().String(), PriorBody: chMarshal(t, &prior), Body: chMarshal(t, c.original), Observed: true}}
		c.manifest = &dispatch.CursorRoots{OperationId: uuid.New().String(), Observed: true, Transaction: tx, TicketId: ticket}
		c.roots = &storage.RootsRecord{FormatVersion: 1, Snapshots: source.Snapshots,
			OutputPrefixes: []string{names.name("transactions/"+tx+"/attempts/1") + "/"}}
		c.pool = &dispatch.ScopeCells{FormatVersion: 1, Account: sc.Account, Container: sc.Container, Prefix: sc.Prefix, Capacity: 1 << 30,
			Allocations: []*dispatch.CellAllocation{{Transaction: tx, Capacity: 1024, FinalCharge: 512, FirstAttempt: c.first}},
			CursorRoots: []*dispatch.CursorRoots{c.manifest}}
		test.edit(&c)
		if r := c.first.Reservation; r != nil {
			if c.original != nil {
				r.Body = chMarshal(t, c.original)
			}
			h := sha256.Sum256(r.Body)
			r.Sha256 = h[:]
		}
		c.manifest.Body = chMarshal(t, c.roots)
		for _, r := range c.pool.CursorRoots {
			h := sha256.Sum256(r.Body)
			r.Sha256 = h[:]
		}
		if v := c.intent; v != nil {
			d := fmt.Sprintf("%x", c.manifest.Sha256)
			v.Identity.Location, v.RootManifest = names.location("transactions/"+tx+"/identity.pb"), &storage.Ref{
				Location: names.location("control/roots/" + d + ".pb"), Sha256: d}
			v.OutputPrefixes, v.Base = c.roots.OutputPrefixes, c.roots.Snapshots[0]
			body := chMarshal(t, v)
			h := sha256.Sum256(body)
			c.manifest.Intent = &dispatch.ReadCreate{OperationId: uuid.New().String(), Body: body, Sha256: h[:], Observed: true}
		}
		slices.SortFunc(c.pool.CursorRoots, func(a, b *dispatch.CursorRoots) int { return bytes.Compare(a.Sha256, b.Sha256) })

		const root = "pool.pb"
		fb, target := newFakeBlob(t, "provider", "p"), newFakeBlob(t, sc.Container, sc.Prefix)
		for _, r := range c.pool.CursorRoots {
			target.seed(fmt.Sprintf("control/roots/%x.pb", r.Sha256), r.Body)
		}
		tag := fb.seed(root, chMarshal(t, c.pool))
		p := catalog.ProbeScopePool(fb.client("check", 1), target.client("check", 1), fb.location(root), sc, c.pool.Capacity)
		before := len(target.events())
		err := catalog.ProbeRecoverPool(p, ctx)
		refused := fakeTypeOf(err) == errors.TypeCorruptMetadata && errors.Details(err).GetPermanent()
		accepted := err == nil || blob.MissingObject(err)
		o, _ := fb.object(root)
		if refused == accepted || refused != test.wantErr || tag != o.ETag || len(target.events()) != before {
			t.Errorf("TestManifestAllocation(%s): recovery %v, root changed %t, target events %d", test.name, err, tag != o.ETag,
				len(target.events())-before)
		}
	}
}

// TestCursorRootsDispatch checks that two independent attachments cannot send the same content-addressed
// manifest twice, and that absence does not release its original charge or open recovery after a restart.
func TestCursorRootsDispatch(t *testing.T) {
	t.Parallel()
	data, err := os.ReadFile("testdata/persisted/v1/read-roots.pb")
	if err != nil {
		t.Fatal(err)
	}
	var roots storage.RootsRecord
	if err := proto.Unmarshal(data, &roots); err != nil {
		t.Fatal(err)
	}
	data = chMarshal(t, &storage.RootsRecord{FormatVersion: 1, Snapshots: roots.Snapshots})
	_, sc := slotIdentity(t)
	hash := sha256.Sum256(data)
	rel := fmt.Sprintf("control/roots/%x.pb", hash)
	tests := []struct {
		name    string
		reply   fakeReply
		wantErr bool
	}{
		{"Success: exact manifest and repeat", fakeAnswered, false},
		{"Success: applied without acknowledgement", fakeLost, false},
		{"Error: absent manifest is never sent again", fakeDropped, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		const root = "pool.pb"
		n := int64(len(data))
		fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, sc.Container, sc.Prefix)
		fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: sc.Account, Container: sc.Container, Prefix: sc.Prefix, Capacity: n}))
		p := catalog.ProbeScopePool(fb.client("p", 1), targets.client("recovery", 1), fb.location(root), sc, n)
		d := catalog.ProbeIdentityDomain(p)
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		args := catalog.ControlAttachArgs{Scope: sc, Incarnation: uuid.New().String(), RetainedControlBytes: n}
		first, err := catalog.ProbeBindDispatch(d, ctx, args, targets.client("first", 1))
		if err != nil {
			t.Fatal(err)
		}
		args.Incarnation = uuid.New().String()
		second, err := catalog.ProbeBindDispatch(d, ctx, args, targets.client("second", 1))
		if err != nil {
			t.Fatal(err)
		}
		req := func() catalog.ControlWrite {
			return catalog.ControlWrite{ID: uuid.New(), Use: catalog.ControlNewGrowth, Put: blob.PutArgs{Location: targets.location(rel), IfNoneMatch: true, SHA256: hash, Size: n, Body: &chBody{data: data}}}
		}
		targets.arm(fakeFault{Match: targets.on(fakePut, rel), Reply: test.reply})
		if _, err := first.Write(ctx, req()); (err != nil) != (test.reply != fakeAnswered) {
			t.Fatalf("%s: first send %v", test.name, err)
		}
		if _, err := second.Write(ctx, req()); err == nil {
			t.Fatalf("%s: duplicate sent", test.name)
		}
		if err := catalog.ProbeStartIdentity(catalog.ProbeIdentityDomain(p), ctx); (err != nil) != test.wantErr {
			t.Fatalf("%s: recover: %v", test.name, err)
		}
		want := [5]int64{n, 0, 0, 0, 0}
		if test.wantErr {
			want = [5]int64{0, n, 0, 0, 0}
		}
		got, err := catalog.ProbeScopeBalance(ctx, p)
		if err != nil || got != want || len(targets.journal(fakeSent, targets.on(fakePut, rel))) != 1 {
			t.Fatalf("%s: charge %v, %v", test.name, got, err)
		}
	}
}
