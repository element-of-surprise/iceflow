package catalog_test

import (
	"crypto/sha256"
	"fmt"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"google.golang.org/protobuf/proto"
)

// TestControlWriterWork drives a DrainMember writer up to, but not through, registration. A lost immutable
// acknowledgement is observable; restart cannot send a missing record or release its pending charge.
func TestControlWriterWork(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, target string
		reply        fakeReply
		wantIntent   bool
	}{
		{"Success: exact ticket-bound immutable work", "", fakeAnswered, true},
		{"Success: applied manifest after lost reply", "/roots/", fakeLost, true},
		{"Error: absent manifest blocks intent", "/roots/", fakeDropped, false},
		{"Success: applied intent after lost reply", "/intent.pb", fakeLost, true},
		{"Error: absent intent remains pending", "/intent.pb", fakeDropped, false},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance := cursorProvider(t, e, 8)
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		now := e.fb.clock.Now()
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		ticket, err := s.Reserve(t.Context(), catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
			Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		holder := ggRegistry(t, e).GetReservation().GetHolderIncarnation()
		e.pubs.policy.allow(e.pubs.process(holder), rcStage(catalog.StageAdmission))
		match := func(r fakeRequest) bool {
			return r.Client == "borrow" && r.Op == fakePut && strings.Contains(r.Name, test.target)
		}
		if test.target != "" {
			e.fb.arm(fakeFault{Match: match, Reply: test.reply})
		}
		err = x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &ticket})
		if err == nil {
			t.Fatalf("%s: unexpected writer pin", test.name)
		}
		intentName := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		if _, ok := e.fb.object(intentName); ok != test.wantIntent {
			t.Fatalf("%s: intent present %v, Pin: %v", test.name, ok, err)
		}
		if test.wantIntent {
			var intent storage.IntentRecord
			ocDecode(t, e.rcEnv, intentName, &intent)
			if intent.GetReservationTicketId() != ticket.ID || intent.TransactionId != string(x.id.Transaction) || len(intent.OutputPrefixes) != 1 {
				t.Fatalf("%s: intent does not bind the reserved work", test.name)
			}
		}
		if err := recoverPool(); (err != nil) != (test.reply == fakeDropped) {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		if test.reply == fakeDropped && balance()[1] == 0 {
			t.Fatalf("%s: dropped create lost funding", test.name)
		}
		if err := s.ReleaseReservation(t.Context(), ticket); err != nil {
			t.Fatalf("%s: release after refused writer pin: %v", test.name, err)
		}
		if err := recoverPool(); (err != nil) != (test.reply == fakeDropped) {
			t.Fatalf("%s: recovery after ticket clearance: %v", test.name, err)
		}
		if b := balance(); (b[1] != 0) != (test.reply == fakeDropped) || b[2] != 0 || ggRegistry(t, e).Reservation != nil {
			t.Fatalf("%s: ticket clearance left the wrong funding or reservation: %v", test.name, b)
		}
		if len(ggRegistry(t, e).Registrations) != 0 || test.target != "" && len(e.fb.journal(fakeSent, match)) != 1 ||
			len(e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "restart" && r.Op == fakePut })) != 0 {
			t.Fatalf("%s: unexpected registration or replay", test.name)
		}
	}
}

// TestControlWriterRegistration is a preimplementation gate for the first limited-dispatch DrainMember writer
// registration, not a production writer route. Through the physical journal and durable fixture state, it observes
// the current refusal at registry insertion: the writer Pin sends no registry write and replaces its ADMITTING attempt
// once, with a terminal ADMISSION_FAILED and never NEW, before the ticket's clearance; the installed or renewed
// reservation keeps its exact bytes and ETag until that clearance replaces them. Neither recovery nor a cold restart
// replays the attempted registration. The pool's enrollment of each write is not observed. The Error row is the
// negative control of checkRefusedRegistry: another client's unaccounted registry write of the same bytes before
// clearance, which the ticket's clearance still accepts.
func TestControlWriterRegistration(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                           string
		renewBefore, renewAfter, rogue bool
		wantErr                        bool
	}{
		{name: "Success: refused registration keeps the installed reservation until clearance"},
		{name: "Success: refused registration keeps a renewed reservation until clearance", renewBefore: true},
		{name: "Success: renewal after the refused registration cannot replace the reservation", renewAfter: true},
		{name: "Error: unaccounted registry write before clearance", renewBefore: true, rogue: true, wantErr: true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance, restart := restartableProvider(t, e, 8)
		x := pcTx{t: t, e: e.rcEnv, p: rcProcess{s: s}, principal: newTestPrincipal()}
		now := e.fb.clock.Now()
		x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(x.principal, "read", x.cmd.Kind())
		x.identify(now)
		statusRel := "transactions/" + string(x.id.Transaction) + "/status.pb"
		intentRel := "transactions/" + string(x.id.Transaction) + "/attempts/1/intent.pb"
		genesis, _ := e.fb.object(crRegistry)
		var marks [4]int
		marks[0] = len(e.fb.events())
		ticket, err := s.Reserve(ctx, catalog.ReserveArgs{Identity: x.id, Command: x.cmd,
			Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute)})
		if err != nil {
			t.Fatal(err)
		}
		if test.renewBefore {
			e.fb.clock.Advance(5 * time.Second)
			if ticket, err = s.RenewReservation(ctx, ticket); err != nil {
				t.Fatalf("%s: renewal before Pin: %v", test.name, err)
			}
		}
		var st storage.StatusRecord
		ocDecode(t, e.rcEnv, statusRel, &st)
		if len(st.Attempts) != 1 || ocAttempt(&st, 1).GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_ADMITTING {
			t.Fatalf("%s: reserved status is not one admitting attempt: %v", test.name, &st)
		}
		admitting, _ := e.fb.object(statusRel)
		held, _ := e.fb.object(crRegistry)
		x.plan = catalog.ExecutionPlan{ConstraintGraph: pcGraph(t)}
		holder := ggRegistry(t, e).GetReservation().GetHolderIncarnation()
		e.pubs.policy.allow(e.pubs.process(holder), rcStage(catalog.StageAdmission))

		marks[1] = len(e.fb.events())
		if err := x.tryPin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &ticket}); err == nil {
			t.Fatalf("%s: unexpected writer pin", test.name)
		}
		pinned := len(e.fb.events())
		failed, _ := e.fb.object(statusRel)
		intentObj, ok := e.fb.object(intentRel)
		if !ok {
			t.Fatalf("%s: refused Pin left no intent", test.name)
		}
		writes := cwWrites(e.fb.events()[marks[1]:pinned], func(fakeRequest) bool { return true })
		if len(writes) != 3 {
			t.Fatalf("%s: refused Pin sent %d writes, want 3: %v", test.name, len(writes), writes)
		}
		for _, w := range writes {
			if w.Request.Client != "borrow" || w.Request.Op != fakePut {
				t.Fatalf("%s: unexpected refused Pin write %v", test.name, w)
			}
		}
		roots, create, status := writes[0].Request, writes[1].Request, writes[2].Request
		if !strings.HasPrefix(roots.Name, e.fb.base+"control/roots/") || !roots.IfNoneMatch ||
			create.Name != e.fb.name(intentRel) || !create.IfNoneMatch || create.Digest != intentObj.Digest ||
			status.Name != e.fb.name(statusRel) || status.IfMatch != admitting.ETag || status.Digest != failed.Digest {
			t.Fatalf("%s: refused Pin's writes are not its roots manifest, intent and terminal status: %v", test.name, writes)
		}
		st.Reset()
		ocDecode(t, e.rcEnv, statusRel, &st)
		if a := ocAttempt(&st, 1); len(st.Attempts) != 1 || a.GetPhase() != storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL ||
			a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_ADMISSION_FAILED {
			t.Fatalf("%s: refused Pin's status is not a terminal admission failure: %v", test.name, &st)
		}
		var intent storage.IntentRecord
		ocDecode(t, e.rcEnv, intentRel, &intent)
		if intent.RegistrationId == "" || intent.GetReservationTicketId() != ticket.ID {
			t.Fatalf("%s: intent does not name the attempted registration of the ticket: %v", test.name, &intent)
		}
		if err := recoverPool(); err != nil {
			t.Fatalf("%s: recovery before clearance: %v", test.name, err)
		}

		if test.renewAfter {
			e.fb.clock.Advance(5 * time.Second)
			if _, err := s.RenewReservation(ctx, ticket); err == nil {
				t.Fatalf("%s: renewed the ticket after its terminal status", test.name)
			}
		}
		if test.rogue {
			o, _ := e.fb.object(crRegistry)
			if _, err := e.fb.client("rogue", 1).Put(ctx, blob.PutArgs{Location: e.fb.location(crRegistry), IfMatch: o.ETag,
				Size: int64(len(o.Data)), SHA256: sha256.Sum256(o.Data), Body: &chBody{data: o.Data}}); err != nil {
				t.Fatalf("%s: rogue registry write: %v", test.name, err)
			}
		}
		cleared, _ := e.fb.object(crRegistry)
		marks[2] = len(e.fb.events())
		if err := s.ReleaseReservation(ctx, ticket); err != nil {
			t.Fatalf("%s: release after refused writer pin: %v", test.name, err)
		}
		marks[3] = len(e.fb.events())
		if err := recoverPool(); err != nil {
			t.Fatalf("%s: recovery after clearance: %v", test.name, err)
		}
		if b := balance(); b[1] != 0 || b[2] != 0 {
			t.Fatalf("%s: clearance left pending or reserved funding: %v", test.name, b)
		}
		final, _ := e.fb.object(crRegistry)
		if _, err := restart(); err != nil {
			t.Fatalf("%s: restart: %v", test.name, err)
		}
		if err := recoverPool(); err != nil {
			t.Fatalf("%s: recovery after restart: %v", test.name, err)
		}

		for _, v := range []struct {
			o        fakeObjectState
			reserved bool
		}{{held, true}, {cleared, true}, {final, false}} {
			var r storage.LifetimesRecord
			if err := proto.Unmarshal(v.o.Data, &r); err != nil {
				t.Fatalf("%s: registry %s: %v", test.name, v.o.ETag, err)
			}
			if len(r.Registrations) != 0 || (r.Reservation != nil) != v.reserved || v.reserved && r.Reservation.TicketId != ticket.ID {
				t.Fatalf("%s: registry %s is not the ticket's reservation or its clearance: %v", test.name, v.o.ETag, &r)
			}
		}
		after := e.fb.events()[pinned:]
		if w := cwWrites(after, func(r fakeRequest) bool { return r.Name != e.fb.name(crRegistry) }); len(w) != 0 {
			t.Fatalf("%s: writes other than the registry's after the refused Pin: %v", test.name, w)
		}
		if o, _ := e.fb.object(statusRel); o.ETag != failed.ETag {
			t.Fatalf("%s: terminal status changed after the refused Pin", test.name)
		}
		if o, _ := e.fb.object(intentRel); o.ETag != intentObj.ETag {
			t.Fatalf("%s: intent changed after the refused Pin", test.name)
		}
		if o, _ := e.fb.object(crRegistry); o.ETag != final.ETag {
			t.Fatalf("%s: registry changed after clearance", test.name)
		}
		err = checkRefusedRegistry(e, marks, test.renewBefore, genesis, held, cleared, final)
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: registry writes: %v", test.name, err)
		}
	}
}

// cwWrites returns the sent PUT and DELETE requests among events whose request satisfies match.
func cwWrites(events []fakeEvent, match func(fakeRequest) bool) []fakeEvent {
	var out []fakeEvent
	for _, ev := range events {
		if ev.Kind == fakeSent && (ev.Request.Op == fakePut || ev.Request.Op == fakeDelete) && match(ev.Request) {
			out = append(out, ev)
		}
	}
	return out
}

// checkRefusedRegistry checks every physical registry write from marks[0], Reserve's start, to the end of e's journal.
// Reserve's accounted installation, and one prior renewal when renewed, must precede marks[1], the refused Pin's start.
// No registry write may follow until marks[2], the ticket's release, whose single clearance must be sent before
// marks[3] and after which nothing may write the registry. Each write must be borrow's, under a lease, and applied as
// the replacement of its predecessor's applied ETag from genesis. held, the registry before the Pin, must be the last
// prior write's result and equal cleared, the registry when release began; final must be the clearance's result. It
// returns the first violation it finds.
func checkRefusedRegistry(e *ggEnv, marks [4]int, renewed bool, genesis, held, cleared, final fakeObjectState) error {
	events := e.fb.events()
	isRegistry := e.fb.on(fakePut, crRegistry)
	between := func(from, to int) []fakeEvent { return cwWrites(events[from:to], isRegistry) }
	prior := between(marks[0], marks[1])
	want := 1
	if renewed {
		want = 2
	}
	if len(prior) != want {
		return fmt.Errorf("%d registry writes before the Pin, want %d: %v", len(prior), want, prior)
	}
	if w := between(marks[1], marks[2]); len(w) != 0 {
		return fmt.Errorf("registry writes between the refused Pin and clearance: %v", w)
	}
	if cleared.ETag != held.ETag || cleared.Digest != held.Digest {
		return fmt.Errorf("registry %s replaced by %s before clearance", held.ETag, cleared.ETag)
	}
	clear := between(marks[2], marks[3])
	if len(clear) != 1 {
		return fmt.Errorf("release sent %d registry writes, want 1: %v", len(clear), clear)
	}
	if w := between(marks[3], len(events)); len(w) != 0 {
		return fmt.Errorf("registry writes after clearance: %v", w)
	}
	sent := slices.Concat(prior, clear)
	var applied []fakeEvent
	for _, ev := range events[marks[0]:] {
		if ev.Kind == fakeApplied && isRegistry(ev.Request) {
			applied = append(applied, ev)
		}
	}
	if len(applied) != len(sent) {
		return fmt.Errorf("%d registry writes applied, %d sent", len(applied), len(sent))
	}
	match := genesis.ETag
	for i, a := range applied {
		r := sent[i].Request
		if r.Client != "borrow" || r.Lease == (blob.LeaseID{}) || a.Request.Client != r.Client || a.Request.Seq != r.Seq ||
			a.Status/100 != 2 || r.IfMatch != match {
			return fmt.Errorf("registry write %v (applied %v) does not replace %s under borrow's lease", sent[i], a, match)
		}
		match = a.ETag
	}
	last := len(prior) - 1
	if applied[last].ETag != held.ETag || prior[last].Request.Digest != held.Digest {
		return fmt.Errorf("held registry %s is not the last write before the Pin", held.ETag)
	}
	if match != final.ETag || clear[0].Request.Digest != final.Digest {
		return fmt.Errorf("clearance did not produce the final registry %s", final.ETag)
	}
	return nil
}
