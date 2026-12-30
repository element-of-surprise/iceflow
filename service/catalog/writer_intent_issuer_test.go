package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"io"
	"strings"
	"sync"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// intentSubstitute is a Store's actual limited attachment that, when the Store sends its first attempt intent inside
// Pin's own section, sends edit's variant of those bytes in its place through the same attachment and records the
// provider root and the count of sent Puts on either side of that one send. Every other write passes through.
type intentSubstitute struct {
	catalog.ControlClient
	edit func(*storage.IntentRecord)
	// root returns the provider root's bytes; puts counts the Puts sent to the provider and the target.
	root func() []byte
	puts func() int

	mu                    sync.Mutex
	sent                  bool
	data, before, after   []byte
	putsBefore, putsAfter int
	err                   error
}

// Write substitutes the first attempt intent and forwards every write.
func (c *intentSubstitute) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if !strings.HasSuffix(w.Put.Location, "/attempts/1/intent.pb") {
		return c.ControlClient.Write(ctx, w)
	}
	var data []byte
	buf := make([]byte, 512)
	for {
		n, err := w.Put.Body.ReadContext(ctx, buf)
		data = append(data, buf[:n]...)
		if err == io.EOF {
			break
		}
		if err != nil {
			return blob.WriteResult{}, err
		}
	}
	var intent storage.IntentRecord
	if err := proto.Unmarshal(data, &intent); err != nil {
		return blob.WriteResult{}, err
	}
	if c.edit != nil {
		c.edit(&intent)
		var err error
		if data, err = (proto.MarshalOptions{Deterministic: true}).Marshal(&intent); err != nil {
			return blob.WriteResult{}, err
		}
	}
	w.Put.Body, w.Put.Size, w.Put.SHA256 = &chBody{data: data}, int64(len(data)), sha256.Sum256(data)
	c.mu.Lock()
	defer c.mu.Unlock()
	c.sent, c.data, c.before, c.putsBefore = true, data, c.root(), c.puts()
	res, err := c.ControlClient.Write(ctx, w)
	c.after, c.putsAfter, c.err = c.root(), c.puts(), err
	return res, err
}

// TestWriterIntentIssuer checks that the limited attachment enrolls and sends a DrainMember writer's immutable intent
// only when its attempt's original observed reservation could have issued it under Store.Pin's contract: a deadline
// no later than the hard deadline, even one within the identity's later admitted deadline, and even after a renewal.
// The actual Store reserves, enrolls and sends the manifest and, inside Pin's own section, the intent that the
// attachment replaces with the case's variant. A refusal is the permanent UnsupportedOperation of a request no retry
// can fix, after which the provider root differs only by its manifest's read confirmation, enrolls no intent and
// no Put was sent beyond that confirmation; an accepted intent is sent once and a cold load accepts it. Writer
// registration stays unsupported, so Pin fails either way.
func TestWriterIntentIssuer(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// renew renews the ticket before Pin, which leaves the original hard deadline unchanged.
		renew bool
		// later moves the intent's deadline that far past the hard deadline; nil sends Pin's intent unchanged.
		later   *time.Duration
		wantErr bool
	}{
		{name: "Success: Pin's intent at its earlier deadline"},
		{name: "Success: deadline equal to the hard deadline", later: new(time.Duration(0))},
		{name: "Success: Pin's intent after a later renewal", renew: true},
		{name: "Error: deadline after the hard deadline within the admitted deadline", later: new(time.Second), wantErr: true},
		{name: "Error: deadline after the hard deadline after a later renewal", renew: true, later: new(time.Second), wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		const pool = "pool.pb"
		cells := newFakeBlob(t, "provider", "p")
		cells.seed(pool, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix,
			Capacity: e.capacity}))
		d := catalog.ProbeIdentityDomain(catalog.ProbeScopePool(cells.client("p", 1), e.fb.client("recover", 1), cells.location(pool), e.scope, e.capacity))
		if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
			t.Fatal(err)
		}
		client := &intentSubstitute{
			root: func() []byte { o, _ := cells.object(pool); return o.Data },
			puts: func() int {
				put := func(r fakeRequest) bool { return r.Op == fakePut }
				return len(e.fb.journal(fakeSent, put)) + len(cells.journal(fakeSent, put))
			},
		}
		args := e.args(uuid.New().String())
		args.Dependencies.Control = storeIdentityDispatch(func(a catalog.ControlAttachArgs) (catalog.ControlClient, error) {
			c, err := catalog.ProbeBindDispatch(d, ctx, a, e.fb.client("borrow", 8))
			if err != nil {
				return nil, err
			}
			client.ControlClient = c
			return client, nil
		})
		s, err := catalog.New(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() {
			if err := s.Close(context.Background()); err != nil {
				t.Error(err)
			}
		})
		s.SetTestClock(e.fb.clock.Now, func(ctx context.Context, d time.Duration) error {
			if err := ctx.Err(); err != nil {
				return err
			}
			e.fb.clock.Advance(d)
			return nil
		})

		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		now := e.fb.clock.Now()
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal),
			Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		hard, pinned := ticket.Deadline, now.Add(3*time.Minute)
		if test.renew {
			e.fb.clock.Advance(10 * time.Second)
			if ticket, err = s.RenewReservation(ctx, ticket); err != nil {
				t.Fatalf("%s: RenewReservation: %v", test.name, err)
			}
		}
		var identity storage.IdentityRecord
		ocDecode(t, e.rcEnv, "transactions/"+string(x.id.Transaction)+"/identity.pb", &identity)
		if !hard.Add(time.Second).Before(identity.GetAdmittedDeadline().AsTime()) || !ggRegistry(t, e).GetReservation().GetHardDeadline().AsTime().Equal(hard) {
			t.Fatalf("%s: fixture deadlines: hard %v, admitted %v", test.name, hard, identity.GetAdmittedDeadline().AsTime())
		}
		if test.later != nil {
			client.edit = func(v *storage.IntentRecord) { v.AbsoluteDeadline = timestamppb.New(hard.Add(*test.later)) }
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		e.pubs.policy.allow(e.pubs.process(ggRegistry(t, e).GetReservation().GetHolderIncarnation()), rcStage(catalog.StageAdmission))
		if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: pinned, Reservation: &ticket}); err == nil {
			t.Fatalf("%s: unexpected writer pin", test.name)
		}

		client.mu.Lock()
		sent, data, before, after, err := client.sent, client.data, client.before, client.after, client.err
		putsSent := client.putsAfter - client.putsBefore
		client.mu.Unlock()
		var intent storage.IntentRecord
		if !sent || proto.Unmarshal(data, &intent) != nil {
			t.Fatalf("%s: Pin sent no intent", test.name)
		}
		want := pinned
		if test.later != nil {
			want = hard.Add(*test.later)
		}
		var prior, root dispatch.ScopeCells
		if err := proto.Unmarshal(before, &prior); err != nil || proto.Unmarshal(after, &root) != nil || len(root.GetAllocations()) != 1 ||
			(len(root.GetAllocations()[0].GetFirstAttempt().GetReservation().GetRenewals()) != 0) != test.renew || !intent.GetAbsoluteDeadline().AsTime().Equal(want) {
			t.Fatalf("%s: fixture root, renewal or intent deadline %v: %v", test.name, intent.GetAbsoluteDeadline().AsTime(), err)
		}
		rel := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		if test.wantErr {
			// The send's only effect is the confirmation of the manifest Pin just created, one provider root write.
			for _, r := range prior.CursorRoots {
				r.Observed = true
			}
			refused := fakeTypeOf(err) == errors.TypeUnsupportedOperation && errors.Details(err).GetPermanent()
			if !refused || !proto.Equal(&prior, &root) || putsSent > 1 || len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel))) != 0 {
				t.Errorf("TestWriterIntentIssuer(%s): got err %v, root otherwise changed %t, %d puts, want a permanent UnsupportedOperation and no intent",
					test.name, err, !proto.Equal(&prior, &root), putsSent)
			}
			continue
		}
		o, ok := e.fb.object(rel)
		recovery := catalog.ProbeRecoverPool(catalog.ProbeScopePool(cells.client("restart", 1), e.fb.client("restart", 1), cells.location(pool), e.scope,
			e.capacity), ctx)
		if err != nil || !ok || !bytes.Equal(o.Data, data) || len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel))) != 1 || recovery != nil {
			t.Errorf("TestWriterIntentIssuer(%s): got err %v, intent stored %t, cold load %v, want one exact send that loads", test.name, err, ok, recovery)
		}
	}
}
