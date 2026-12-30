package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"math"
	"slices"
	"sort"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// writerCandidate records the Store's proposed registry replacement during a single synchronous writer Pin.
// The inner dispatch client still decides what it can enroll and send; this wrapper grants nothing.
type writerCandidate struct {
	catalog.ControlClient
	registry string
	backend  *fakeBlob
	capture  bool
	writes   []catalog.ControlWrite
	bodies   [][]byte
	ids      []uuid.UUID
	cut      int
	refusal  error
	compare  func(catalog.ControlWrite, []byte)
}

// writerInventory forwards each real listing, then either reports one extra counted maintenance object
// or runs a fixture replacement that changes the provider version without changing the catalog inventory.
type writerInventory struct {
	blob.Store
	occupied blob.ObjectInfo
	replace  func()
}

// List applies the fixture change only on successful completion of the underlying maintenance listing.
func (s writerInventory) List(ctx context.Context, prefix string, visit func(blob.ObjectInfo) error) error {
	if err := s.Store.List(ctx, prefix, visit); err != nil {
		return err
	}
	if prefix == "maintenance/" {
		if s.replace != nil {
			s.replace()
			return nil
		}
		return visit(s.occupied)
	}
	return nil
}

// TestWriterStatusStore checks the status replacement made by Pin over the existing fake control provider.
// Its status IfMatch names the admitting status, not the registry; this is not limited-dispatcher evidence.
func TestWriterStatusStore(t *testing.T) {
	t.Parallel()
	e := newRCEnv(t, rcOptions{})
	x := pcReserve(t, e, e.open())
	status := rtTxRel(x.id.Transaction, "status.pb")
	prior, ok := e.fb.object(status)
	if !ok {
		t.Fatal("missing reserved status")
	}
	mark := len(e.fb.events())
	e.fb.clock.Advance(time.Second)
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: e.fb.clock.Now().Add(3 * time.Minute), Reservation: &x.ticket})
	var reg storage.LifetimesRecord
	ocDecode(t, e, crRegistry, &reg)
	next, ok := e.fb.object(status)
	if !ok || len(reg.Registrations) != 1 || next.ETag == prior.ETag {
		t.Fatal("missing registered writer or new status")
	}
	if err := catalog.ProbeWriterStatus(t.Context(), x.intent, reg.Registrations[0], prior.Data, next.Data); err != nil {
		t.Fatal(err)
	}
	sends := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, status))
	if len(sends) != 1 || sends[0].Request.IfMatch != prior.ETag || sends[0].Request.Lease != (blob.LeaseID{}) ||
		sends[0].Request.Digest != sha256.Sum256(next.Data) || sends[0].Request.Size != int64(len(next.Data)) {
		t.Fatalf("incorrect status replacement: %v", sends)
	}
}

// Write snapshots each selected request's bytes and substitutes an identical fresh reader for the inner client.
func (c *writerCandidate) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	c.ids = append(c.ids, w.ID)
	if c.capture && w.Put.Location == c.registry {
		c.cut = len(c.backend.events())
		b, err := fakeReadBody(ctx, w.Put)
		if err != nil {
			return blob.WriteResult{}, err
		}
		w.Put.Body = nil
		c.writes, c.bodies = append(c.writes, w), append(c.bodies, b)
		c.compare(w, b)
		w.Put.Body = &chBody{data: b}
		res, err := c.ControlClient.Write(ctx, w)
		c.refusal = err
		return res, err
	}
	return c.ControlClient.Write(ctx, w)
}

// checkWriterRequest substitutes metadata or bytes of the intercepted insertion. Shape and body refusals must
// precede target I/O; a syntactically valid version from the status target must not price a registry request.
func checkWriterRequest(t *testing.T, e *rcEnv, w catalog.ControlWrite, body []byte, compare func(catalog.ControlWrite) (int64, error)) {
	t.Helper()
	status := rtTxRel(w.Work.Transaction, "status.pb")
	current, ok := e.fb.object(status)
	if !ok || !current.ETag.Valid() || current.ETag == w.Put.IfMatch {
		t.Fatal("fixture needs distinct registry and status versions")
	}
	tests := []struct {
		name string
		edit func(*catalog.ControlWrite)
		want errors.Type
	}{
		{"Error: proposed version belongs to status", func(q *catalog.ControlWrite) { q.Put.IfMatch = current.ETag }, errors.TypePreconditionFailed},
		{"Error: stale registry condition", func(q *catalog.ControlWrite) { q.Put.IfMatch = `"stale-registry"` }, errors.TypePreconditionFailed},
		{"Error: malformed transaction", func(q *catalog.ControlWrite) { q.Work.Transaction = "invalid" }, errors.TypeInvalidArgument},
		{"Error: wrong target", func(q *catalog.ControlWrite) { q.Put.Location = e.fb.location(status) }, errors.TypeInvalidArgument},
		{"Error: second attempt", func(q *catalog.ControlWrite) { q.Work.Attempt = 2 }, errors.TypeInvalidArgument},
		{"Error: no gate", func(q *catalog.ControlWrite) { q.Put.LeaseID = blob.LeaseID{} }, errors.TypeInvalidArgument},
		{"Error: create condition", func(q *catalog.ControlWrite) { q.Put.IfNoneMatch = true }, errors.TypeInvalidArgument},
		{"Error: weak condition", func(q *catalog.ControlWrite) { q.Put.IfMatch = `W/"1"` }, errors.TypeInvalidArgument},
		{"Error: reused work budget", func(q *catalog.ControlWrite) { q.Use = catalog.ControlRequired }, errors.TypeInvalidArgument},
		{"Error: new work budget", func(q *catalog.ControlWrite) { q.Begin = &catalog.ControlCompletionBudget{} }, errors.TypeInvalidArgument},
		{"Error: absent operation identity", func(q *catalog.ControlWrite) { q.ID = uuid.Nil() }, errors.TypeInvalidArgument},
		{"Error: reader registration", func(q *catalog.ControlWrite) { q.RegisterRead = model.RegistrationID(uuid.New()) }, errors.TypeInvalidArgument},
		{"Error: reader renewal", func(q *catalog.ControlWrite) { q.RenewReader = model.RegistrationID(uuid.New()) }, errors.TypeInvalidArgument},
		{"Error: other digest", func(q *catalog.ControlWrite) { q.Put.SHA256[0] ^= 0xff }, errors.TypeInvalidArgument},
		{"Error: truncated body", func(q *catalog.ControlWrite) { q.Put.Body = &chBody{data: body[:len(body)-1]} }, errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		q := w
		q.Put.Body = &chBody{data: body}
		test.edit(&q)
		mark := len(e.fb.events())
		n, err := compare(q)
		events := e.fb.events()[mark:]
		if diff := rcCheckErr(err, true, test.want, rcAnyPermanence); diff != "" || n != 0 ||
			test.want == errors.TypeInvalidArgument && len(events) != 0 || cwReadsOnly(events) != nil {
			t.Errorf("%s: priced %d bytes, %d events: %s", test.name, n, len(events), diff)
		}
	}
}

// TestWriterCandidate checks the proposed, never dispatched writer row against the installed or renewed ticket and
// immutable intent. A separate pool recovery inside the fixture's interception confirms only that intent. The
// comparison before and after that observation never changes the actual registry. Both start without other rows.
func TestWriterCandidate(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		renew bool
	}{
		{"Success: candidate adds exactly the installed ticket's writer", false},
		{"Success: candidate adds exactly the renewed ticket's writer", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := &writerCandidate{registry: e.fb.location(crRegistry), backend: e.fb}
		h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient { c.ControlClient = inner; return c })
		now := e.fb.clock.Now()
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: h.s}, principal: newTestPrincipal()}
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		ticket, err := h.s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatalf("%s: reserve: %v", test.name, err)
		}
		for i := 0; test.renew && i < 2; i++ {
			e.fb.clock.Advance(6 * time.Second)
			if ticket, err = h.s.RenewReservation(ctx, ticket); err != nil {
				t.Fatalf("%s: renew: %v", test.name, err)
			}
		}
		prior := ggRegistry(t, e)
		held, _ := e.fb.object(crRegistry)
		if len(prior.Registrations) != 0 || prior.Reservation.GetTicketId() != ticket.ID {
			t.Fatalf("%s: wrong registry before Pin", test.name)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		e.pubs.policy.allow(e.pubs.process(ticket.Holder), rcStage(catalog.StageAdmission))
		mark := len(e.fb.events())
		p := catalog.ProbeScopePool(h.cells.client("compare", 1), e.fb.client("compare", 1), h.cells.location(cwPool), e.scope, e.capacity)
		c.compare = func(w catalog.ControlWrite, body []byte) {
			r := cwPoolRecord(t, h.cells)
			if len(r.CursorRoots) != 1 || r.CursorRoots[0].Intent == nil || r.CursorRoots[0].Intent.Observed {
				t.Fatal("expected a pending immutable writer intent")
			}
			if err := catalog.ProbeWriterInsertion(ctx, p, w.Work.Transaction, body); rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
				t.Fatalf("%s: comparison before intent observation: %v", test.name, err)
			}
			if err := h.recoverPool(); err != nil {
				t.Fatalf("%s: outside observation of actual intent: %v", test.name, err)
			}
			r.CursorRoots[0].Intent.Observed = true
			if !proto.Equal(r, cwPoolRecord(t, h.cells)) {
				t.Fatal("recovery did not settle exactly the pending intent")
			}
			if err := catalog.ProbeWriterInsertion(ctx, p, w.Work.Transaction, body); err != nil {
				t.Fatalf("%s: comparison after intent observation: %v", test.name, err)
			}
			before := len(e.fb.events())
			providerMark := len(h.cells.events())
			growth, err := catalog.ProbeWriterTargets(ctx, p, w.Work.Transaction, body)
			if err != nil || growth != int64(len(body)-len(held.Data)) || cwReadsOnly(e.fb.events()[before:]) != nil {
				t.Fatalf("%s: target-cost comparison on actual Pin: growth %d, err %v", test.name, growth, err)
			}
			readNames := func(events []fakeEvent) []string {
				var names []string
				for _, event := range events {
					if event.Kind == fakeSent && event.Request.Client == "compare" && event.Request.Op == fakeGet {
						names = append(names, event.Request.Name)
					}
				}
				return names
			}
			baseline := readNames(h.cells.events()[providerMark:])
			providerMark = len(h.cells.events())
			mark := len(e.fb.events())
			w.Put.Body = &chBody{data: body}
			regWidth := uint32(len(w.Put.IfMatch))
			encoded, err := catalog.ProbeFundingBytes(ctx, p, w, 1<<30, regWidth, 128)
			events := e.fb.events()[mark:]
			if got := readNames(h.cells.events()[providerMark:]); len(baseline) == 0 || !slices.Equal(got, baseline) {
				t.Fatalf("%s: provider GETs with request %v, without %v", test.name, got, baseline)
			}
			reads := readNames(events)
			reg, status := e.fb.name(crRegistry), e.fb.name(rtTxRel(w.Work.Transaction, "status.pb"))
			if err != nil || encoded <= 5*64<<20 || cwReadsOnly(events) != nil || !slices.Equal(reads, []string{reg, status, reg, status}) {
				t.Fatalf("%s: joint comparison on actual Pin: root bytes %d, reads %v, err %v", test.name, encoded, reads, err)
			}
			checkWriterRequest(t, e.rcEnv, w, body, func(q catalog.ControlWrite) (int64, error) {
				return catalog.ProbeFundingBytes(ctx, p, q, 1<<30, 128, 128)
			})
			// Five later receipts alone require five complete catalog bodies, before any protobuf framing.
			readerShort := &chBody{data: body}
			short := w
			short.Put.Body = readerShort
			cellsBefore, targetsBefore := len(h.cells.events()), len(e.fb.events())
			nShort, err := catalog.ProbeFundingBytes(ctx, p, short, 5*64<<20, regWidth, 128)
			if diff := rcCheckErr(err, true, errors.TypeResourceExhausted, rcPermanent); diff != "" || nShort != 0 ||
				readerShort.off != 0 || len(h.cells.events()) != cellsBefore || len(e.fb.events()) != targetsBefore {
				t.Fatalf("%s: impossible root read %d body bytes, %d provider and %d target events: %s", test.name,
					readerShort.off, len(h.cells.events())-cellsBefore, len(e.fb.events())-targetsBefore, diff)
			}
			for _, limit := range []int64{encoded, encoded - 1} {
				reader := &chBody{data: body}
				q := w
				q.Put.Body = reader
				mark := len(e.fb.events())
				n, err := catalog.ProbeFundingBytes(ctx, p, q, limit, regWidth, 128)
				if limit == encoded && (err != nil || n != encoded) || limit < encoded &&
					(rcCheckErr(err, true, errors.TypeResourceExhausted, rcRetryable) != "" || n != 0) ||
					reader.off != len(body) || !slices.Equal(readNames(e.fb.events()[mark:]), reads) {
					t.Fatalf("%s: exact projection %d, root limit %d: priced %d, consumed %d bytes: %v", test.name, encoded, limit, n, reader.off, err)
				}
			}
			for _, test := range []struct {
				name  string
				edit  func(*catalog.ControlWrite)
				width uint32
				kind  errors.Type
			}{
				{"Error: missing digest before fixed shortfall", func(q *catalog.ControlWrite) { q.Put.SHA256 = model.Digest{} }, regWidth, errors.TypeInvalidArgument},
				{"Error: oversized input before fixed shortfall", func(q *catalog.ControlWrite) { q.Put.Size = 64<<20 + 1 }, regWidth, errors.TypeInvalidArgument},
				{"Error: unrepresentable history before I/O", nil, math.MaxUint32, errors.TypeUnsupportedOperation},
			} {
				q := w
				reader := &chBody{data: body}
				q.Put.Body = reader
				if test.edit != nil {
					test.edit(&q)
				}
				cells, targets := len(h.cells.events()), len(e.fb.events())
				n, err := catalog.ProbeFundingBytes(ctx, p, q, 5*64<<20, test.width, 128)
				if diff := rcCheckErr(err, true, test.kind, rcPermanent); diff != "" || n != 0 || reader.off != 0 ||
					len(h.cells.events()) != cells || len(e.fb.events()) != targets {
					t.Fatalf("%s: priced %d, read %d: %s", test.name, n, reader.off, diff)
				}
			}
			// Find the first width at which the full projection no longer fits protobuf.
			// The receipt alone still fits there; the wrapper and existing root decide the outcome.
			probe := func(width uint32, limit int64) (int, error) {
				reader := &chBody{data: body}
				q := w
				q.Put.Body = reader
				_, err := catalog.ProbeFundingBytes(ctx, p, q, limit, width, 128)
				return reader.off, err
			}
			pos := sort.Search(1<<28, func(i int) bool {
				_, err := probe(regWidth+uint32(i), math.MaxInt32)
				if err != nil && rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent) != "" {
					t.Fatalf("unexpected full projection error: %v", err)
				}
				return err != nil
			})
			if pos == 0 || pos == 1<<28 {
				t.Fatal("missing full-projection boundary")
			}
			width := regWidth + uint32(pos)
			if used, err := probe(width, math.MaxInt32); used != len(body) || rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent) != "" {
				t.Fatalf("full projection at width %d consumed %d: %v", width, used, err)
			}
			cells, targets := len(h.cells.events()), len(e.fb.events())
			if used, err := probe(width, 1<<30); used != 0 || rcCheckErr(err, true, errors.TypeResourceExhausted, rcPermanent) != "" ||
				cells != len(h.cells.events()) || targets != len(e.fb.events()) {
				t.Fatalf("early refusal at width %d consumed %d: %v", width, used, err)
			}
			// A smaller status bound is checked against the observed status, not the incoming registry condition.
			reader := &chBody{data: body}
			q := w
			q.Put.Body = reader
			statusCut := len(e.fb.events())
			n, err := catalog.ProbeFundingBytes(ctx, p, q, 1<<30, regWidth, 2)
			if diff := rcCheckErr(err, true, errors.TypeUnsupportedOperation, rcPermanent); diff != "" || n != 0 ||
				reader.off != len(body) || !slices.Contains(readNames(e.fb.events()[statusCut:]), status) {
				t.Fatalf("%s: narrow status bound: priced %d, consumed %d request bytes: %s (%v)", test.name, n, reader.off, diff, err)
			}
			for _, limits := range []struct {
				name             string
				root             int64
				registry, status uint32
				kind             errors.Type
			}{
				{"Error: no root encoding room", 0, 128, 128, errors.TypeInvalidArgument},
				{"Error: root beyond protobuf ceiling", math.MaxInt32 + 1, 128, 128, errors.TypeInvalidArgument},
				{"Error: invalid status width", 1 << 30, 128, 1, errors.TypeInvalidArgument},
				{"Error: invalid registry width", 1 << 30, 1, 128, errors.TypeInvalidArgument},
				{"Error: request condition exceeds registry policy by one byte", 1 << 30, regWidth - 1, 128, errors.TypeUnsupportedOperation},
			} {
				reader := &chBody{data: body}
				q := w
				q.Put.Body = reader
				rootCut, targetCut := len(h.cells.events()), len(e.fb.events())
				n, err := catalog.ProbeFundingBytes(ctx, p, q, limits.root, limits.registry, limits.status)
				if diff := rcCheckErr(err, true, limits.kind, rcPermanent); diff != "" || n != 0 || reader.off != 0 ||
					len(h.cells.events()) != rootCut || len(e.fb.events()) != targetCut {
					t.Fatalf("%s: priced %d, consumed %d request bytes: %s (%v)", limits.name, n, reader.off, diff, err)
				}
			}
			slot, ok := h.cells.object(cwPool + ".cells/" + string(w.Work.Transaction) + ".pb")
			if !ok {
				t.Fatal("missing writer cell")
			}
			var cell dispatch.IdentitySlot
			if err := proto.Unmarshal(slot.Data, &cell); err != nil {
				t.Fatal(err)
			}
			first := cwFirst(t, h.cells, string(w.Work.Transaction))
			ids := []string{cell.Create.OperationId, cell.Status.OperationId, first.OperationId, first.Reservation.OperationId,
				r.CursorRoots[0].OperationId, r.CursorRoots[0].Intent.OperationId}
			if test.renew && len(first.Reservation.Renewals) != 2 {
				t.Fatal("renewed fixture needs both an earlier and a current renewal")
			}
			gates := []string{prior.Reservation.LaneLeaseId, first.Reservation.GateLeaseId}
			for _, renewal := range first.Reservation.Renewals {
				ids = append(ids, renewal.OperationId)
				gates = append(gates, renewal.GateLeaseId)
			}
			for _, gate := range gates {
				id, err := uuid.Parse(gate)
				if err != nil {
					t.Fatal(err)
				}
				q := w
				q.Put.LeaseID, q.Put.Body = blob.LeaseID(id), &chBody{data: body}
				before, cells := len(e.fb.events()), len(h.cells.events())
				n, err := catalog.ProbeFundingBytes(ctx, p, q, 1<<30, 128, 128)
				if diff := rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent); diff != "" || n != 0 ||
					len(e.fb.events()) != before || cwReadsOnly(h.cells.events()[cells:]) != nil {
					t.Fatalf("%s: reused ticket lease %s priced at %d: %s", test.name, gate, n, diff)
				}
			}
			// A root collision needs no cell; initialization IDs are known after the manifest cell alone.
			for _, id := range ids {
				q := w
				q.ID, err = uuid.Parse(id)
				if err != nil {
					t.Fatal(err)
				}
				q.Put.Body = &chBody{data: body}
				before, cells := len(e.fb.events()), len(h.cells.events())
				n, err := catalog.ProbeFundingBytes(ctx, p, q, 1<<30, 128, 128)
				if diff := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); diff != "" || n != 0 ||
					len(e.fb.events()) != before || cwReadsOnly(h.cells.events()[cells:]) != nil {
					t.Errorf("%s: retained operation %s priced at %d after %d target events: %s", test.name, id, n, len(e.fb.events())-before, diff)
				}
				wantReads := []string{h.cells.name(cwPool)}
				if id == cell.Create.OperationId || id == cell.Status.OperationId {
					wantReads = append(wantReads, h.cells.name(cwPool+".cells/"+string(w.Work.Transaction)+".pb"))
				}
				if got := readNames(h.cells.events()[cells:]); !slices.Equal(got, wantReads) {
					t.Errorf("%s: retained operation %s needed provider reads %v, want %v", test.name, id, got, wantReads)
				}
			}
			obj := blob.ObjectInfo{Ref: model.ObjectRef{Location: e.fb.location("maintenance/zz-occupied"), Size: e.capacity}, ETag: `"occupied"`}
			full := catalog.ProbeScopePool(h.cells.client("compare-full", 1), writerInventory{Store: e.fb.client("full", 1), occupied: obj},
				h.cells.location(cwPool), e.scope, e.capacity)
			growth, err = catalog.ProbeWriterTargets(ctx, full, w.Work.Transaction, body)
			if diff := rcCheckErr(err, true, errors.TypeResourceExhausted, rcRetryable); diff != "" || growth != 0 {
				t.Fatalf("%s: counted target space was not withheld from the comparison: growth %d, %s", test.name, growth, diff)
			}
			// Plant identical provider bytes at another version during the last list. The comparison must not
			// combine its first version's pending room with a later inventory; no target mutation is involved.
			old, _ := h.cells.object(cwPool)
			var replaced blob.ETag
			moving := writerInventory{Store: e.fb.client("moving", 1), replace: func() { replaced = h.cells.seed(cwPool, old.Data) }}
			stale := catalog.ProbeScopePool(h.cells.client("compare-stale", 1), moving, h.cells.location(cwPool), e.scope, e.capacity)
			growth, err = catalog.ProbeWriterTargets(ctx, stale, w.Work.Transaction, body)
			if diff := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" || growth != 0 ||
				!replaced.Valid() || old.ETag == replaced {
				t.Fatalf("%s: changed root yielded target funding: growth %d, %s", test.name, growth, diff)
			}
		}
		c.capture = true
		err = x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &ticket})
		c.capture = false
		if len(c.writes) != 1 || rcCheckErr(c.refusal, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" ||
			rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
			t.Fatalf("%s: got %d registry candidates, dispatch: %v, Pin: %v", test.name, len(c.writes), c.refusal, err)
		}
		w, b := c.writes[0], c.bodies[0]
		if i := slices.Index(c.ids, w.ID); i < 0 || slices.Contains(c.ids[i+1:], w.ID) {
			t.Fatalf("%s: candidate reuses a physical request ID", test.name)
		}
		var gate blob.LeaseID
		for _, ev := range e.fb.events()[mark:c.cut] {
			if ev.Kind != fakeApplied || ev.Status/100 != 2 || ev.Request.Name != e.fb.name(crRegistry) {
				continue
			}
			switch ev.Request.Op {
			case fakeAcquire:
				gate = ev.Request.Lease
				if ev.Request.Client != "borrow" {
					gate = blob.LeaseID{}
				}
			case fakeRelease:
				gate = blob.LeaseID{}
			}
		}
		r := cwFirst(t, h.cells, string(x.id.Transaction)).Reservation
		gateID := uuid.UUID(w.Put.LeaseID).String()
		if gate != w.Put.LeaseID || gateID == r.GateLeaseId {
			t.Fatalf("%s: candidate does not name this Pin's fresh registry lease", test.name)
		}
		for _, n := range r.Renewals {
			if gateID == n.GateLeaseId {
				t.Fatalf("%s: candidate reuses the renewal's registry lease", test.name)
			}
		}
		if w.ID == uuid.Nil() || w.Work.Transaction != x.id.Transaction || w.Work.Attempt != 1 || w.Use != catalog.ControlNewGrowth || w.Begin != nil ||
			!w.RegisterRead.IsZero() || !w.RenewReader.IsZero() || w.Put.IfNoneMatch || w.Put.IfMatch != held.ETag || w.Put.LeaseID == (blob.LeaseID{}) ||
			uuid.UUID(w.Put.LeaseID).String() == prior.Reservation.LaneLeaseId || w.Put.Size != int64(len(b)) || w.Put.SHA256 != sha256.Sum256(b) {
			t.Fatalf("%s: wrong proposed operation, condition, gate or body", test.name)
		}
		var next storage.LifetimesRecord
		if err := proto.Unmarshal(b, &next); err != nil {
			t.Fatal(err)
		}
		intentName := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		var v storage.IntentRecord
		ocDecode(t, e.rcEnv, intentName, &v)
		obj, ok := e.fb.object(intentName)
		pool := cwPoolRecord(t, h.cells)
		if !ok || len(pool.CursorRoots) != 1 {
			t.Fatalf("%s: missing immutable intent or its manifest enrollment", test.name)
		}
		m := pool.CursorRoots[0]
		rootsName := fmt.Sprintf("control/roots/%x.pb", m.Sha256)
		roots, ok := e.fb.object(rootsName)
		if !ok || !m.Observed || m.Transaction != string(ticket.Transaction) || m.TicketId != ticket.ID ||
			!bytes.Equal(roots.Data, m.Body) || !bytes.Equal(roots.Digest[:], m.Sha256) ||
			!bytes.Equal(obj.Data, m.Intent.GetBody()) || !bytes.Equal(obj.Digest[:], m.Intent.GetSha256()) ||
			v.GetRootManifest().GetLocation() != e.fb.location(rootsName) || v.RootManifest.GetSha256() != fmt.Sprintf("%x", roots.Digest) {
			t.Fatalf("%s: immutable evidence does not bind both references to the ticket", test.name)
		}
		i := slices.IndexFunc(next.Registrations, func(g *storage.Registration) bool { return g.Id == v.RegistrationId })
		if i < 0 {
			t.Fatalf("%s: proposed writer not named by intent", test.name)
		}
		g := next.Registrations[i]
		if g.Kind != storage.RegistrationKind_REGISTRATION_KIND_WRITER || g.State != storage.RegistrationState_REGISTRATION_STATE_LIVE ||
			g.Incarnation != ticket.Holder || v.RegistrationIncarnation != ticket.Holder || v.GetReservationTicketId() != ticket.ID ||
			g.GetAttempt().GetTransactionId() != string(ticket.Transaction) || v.TransactionId != string(ticket.Transaction) || g.Attempt.AttemptId != 1 || v.AttemptId != 1 ||
			g.Attempt.GetIntent().GetLocation() != e.fb.location(intentName) || g.Attempt.Intent.GetSha256() != fmt.Sprintf("%x", obj.Digest) ||
			!proto.Equal(g.RootSnapshot, v.Base) || !proto.Equal(g.RootManifest, v.RootManifest) || !proto.Equal(g.AbsoluteDeadline, v.AbsoluteDeadline) ||
			!g.AbsoluteDeadline.AsTime().Equal(now.Add(3*time.Minute)) ||
			!slices.Equal(g.OutputPrefixes, v.OutputPrefixes) || len(g.OutputPrefixes) == 0 || !g.ExpiresAt.AsTime().After(e.fb.clock.Now()) || g.ExpiresAt.AsTime().After(g.AbsoluteDeadline.AsTime()) {
			t.Fatalf("%s: writer row differs from its ticket or immutable intent", test.name)
		}
		next.Registrations = slices.Delete(next.Registrations, i, i+1)
		want := proto.CloneOf(prior)
		want.Revision++
		got, _ := e.fb.object(crRegistry)
		if !proto.Equal(&next, want) || got.ETag != held.ETag || !bytes.Equal(got.Data, held.Data) || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
			t.Fatalf("%s: wrong proposed delta or registry changed on refusal", test.name)
		}
		if err := h.s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatalf("%s: normal ticket release: %v", test.name, err)
		}
	}
}
