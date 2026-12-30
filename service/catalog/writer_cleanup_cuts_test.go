package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestWriterResolverTicketClear separates the resolver's writer removal from the issuer's first ticket-only clear.
// The clear is conditioned on the registry ETag and gate, not the current publication lane lease. The fixture
// funds no first-clear promise and grants no production authority to issue or recover the clear.
func TestWriterResolverTicketClear(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		anotherLane bool
	}{
		{"Success: original issuer clears after resolver removed the writer", false},
		{"Success: another lane lease without a registry installation does not stop the clear", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		x := pcWriter(t)
		e := x.e
		resolver := e.open()
		installed, _ := e.fb.object(crRegistry)
		var before storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &before)
		if len(before.Registrations) != 1 || before.Reservation.GetTicketId() != x.ticket.ID {
			t.Fatalf("%s: expected one writer with its original ticket", test.name)
		}
		const laneName = "control/publication"
		lane, exists := e.fb.object(laneName)
		if !exists || !lane.Leased || uuid.UUID(lane.Lease).String() != before.Reservation.GetLaneLeaseId() {
			t.Fatalf("%s: original issuer did not hold the recorded publication lane", test.name)
		}
		until := before.Registrations[0].ExpiresAt.AsTime()
		if ticketEnd := before.Reservation.ExpiresAt.AsTime(); ticketEnd.After(until) {
			until = ticketEnd
		}
		e.fb.clock.Advance(until.Add(time.Minute).Sub(e.fb.clock.Now()))
		mark := len(e.fb.events())
		result, err := resolver.s.ResolveTransaction(ctx, x.id.Transaction)
		if err != nil || result.Type() != model.TransactionResultTypeUncommitted {
			t.Fatalf("%s: resolver did not verify an uncommitted outcome: %v", test.name, err)
		}
		removed, _ := e.fb.object(crRegistry)
		var middle storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &middle)
		resolverEvents := e.fb.events()[mark:]
		rm := cwWrites(resolverEvents, e.fb.on(fakePut, crRegistry))
		if len(rm) != 1 || rm[0].Request.Client != resolver.client || rm[0].Request.IfMatch != installed.ETag ||
			removed.ETag == installed.ETag || middle.Revision != before.Revision+1 || len(middle.Registrations) != 0 ||
			!proto.Equal(middle.Reservation, before.Reservation) {
			t.Fatalf("%s: resolver did not remove only the writer", test.name)
		}
		wantRemoved := proto.CloneOf(&before)
		wantRemoved.Revision++
		wantRemoved.Registrations = nil
		land, ok := cwApplied(resolverEvents, rm[0])
		status := rtTxRel(x.id.Transaction, "status.pb")
		terminal, _ := e.fb.object(status)
		var decision storage.StatusRecord
		if err := decision.UnmarshalVT(terminal.Data); err != nil || len(decision.Attempts) != 1 {
			t.Fatalf("%s: malformed resolver terminal: %v", test.name, err)
		}
		headID, err := uuid.Parse(decision.Attempts[0].GetFenceEvidence().GetLeaseId())
		if err != nil || !ok || land.Status/100 != 2 || land.ETag != removed.ETag || !bytes.Equal(removed.Data, chMarshal(t, wantRemoved)) ||
			rm[0].Request.Digest != sha256.Sum256(removed.Data) || !acquiredWriterFence(e, resolverEvents, crRegistry, resolver.client, rm[0].Request.Lease) ||
			!acquiredWriterFence(e, resolverEvents, "catalog/current.pb", resolver.client, blob.LeaseID(headID)) {
			t.Fatalf("%s: removal did not apply the resolver's exact edit in its own paired section", test.name)
		}
		mark = len(e.fb.events())
		err = resolver.s.ReleaseReservation(ctx, x.ticket)
		if diff := rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent); diff != "" || len(e.fb.events()) != mark {
			t.Fatalf("%s: resolver used another issuer's ticket: %s", test.name, diff)
		}
		lane, exists = e.fb.object(laneName)
		if !exists || lane.Leased {
			t.Fatalf("%s: original lane did not expire", test.name)
		}
		var other blob.LeaseID
		if test.anotherLane {
			other = blob.LeaseID(uuid.New())
			c := e.fb.client("separate-lane", 1)
			if _, err := c.AcquireLease(ctx, blob.LeaseArgs{Location: e.fb.location(laneName), ID: other, Duration: time.Minute}); err != nil {
				t.Fatal(err)
			}
		}
		mark = len(e.fb.events())
		held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Hold: true})
		call := chGo(ctx, func() error { return x.p.s.ReleaseReservation(ctx, x.ticket) })
		req := held.InFlight()
		gate, _ := e.fb.object(crRegistry)
		head, _ := e.fb.object("catalog/current.pb")
		lane, _ = e.fb.object(laneName)
		events := e.fb.events()[mark:]
		terminalRead := false
		for _, ev := range events {
			if ev.Kind == fakeApplied && ev.Request.Op == fakeGet && ev.Request.Name == e.fb.name(status) &&
				ev.Request.Client == x.p.client && ev.Status == 200 && ev.ETag == terminal.ETag && ev.Request.Seq < req.Seq {
				terminalRead = true
			}
		}
		if req.Client != x.p.client || req.IfMatch != removed.ETag || req.IfNoneMatch || !gate.Leased || req.Lease != gate.Lease ||
			!terminalRead || gate.Lease == rm[0].Request.Lease || !head.Leased || !acquiredWriterFence(e, events, crRegistry, x.p.client, gate.Lease) ||
			!acquiredWriterFence(e, events, "catalog/current.pb", x.p.client, head.Lease) ||
			lane.Leased != test.anotherLane || test.anotherLane && lane.Lease != other {
			t.Fatalf("%s: wrong issuer, paired section, registry condition or lane", test.name)
		}
		want := proto.CloneOf(&middle)
		want.Revision++
		want.Reservation = nil
		wire := chMarshal(t, want)
		if !bytes.Equal(req.body, wire) || req.Digest != sha256.Sum256(wire) || req.Size != int64(len(wire)) {
			t.Fatalf("%s: first clear changed more than the ticket", test.name)
		}
		applied := held.Apply()
		held.Respond(fakeAnswered)
		if err := call.wait(t); err != nil {
			t.Fatal(err)
		}
		cleared, _ := e.fb.object(crRegistry)
		head, _ = e.fb.object("catalog/current.pb")
		final, _ := e.fb.object(status)
		lane, _ = e.fb.object(laneName)
		events = e.fb.events()[mark:]
		if cleared.Leased || head.Leased || applied.Status/100 != 2 || applied.ETag != cleared.ETag || cleared.ETag == removed.ETag || !bytes.Equal(cleared.Data, wire) ||
			final.ETag != terminal.ETag || !bytes.Equal(final.Data, terminal.Data) ||
			len(cwWrites(events, func(fakeRequest) bool { return true })) != 1 ||
			lane.Leased != test.anotherLane || test.anotherLane && lane.Lease != other {
			t.Fatalf("%s: wrong final registry, status or lane", test.name)
		}
		mark = len(e.fb.events())
		if err := x.p.s.ReleaseReservation(ctx, x.ticket); err != nil || len(e.fb.events()) != mark {
			t.Fatalf("%s: issuer replayed an acknowledged clear: %v", test.name, err)
		}
	}
}

// TestWriterCleanupCuts holds the actual registry PUT for each supported Store cleanup shape over fake control.
// The backend may apply a lost send while its gate is live, not after expiry. Reading a terminal status neither
// observes that registry write nor repairs it. No provider enrollment, refund or recovery clear is exercised.
func TestWriterCleanupCuts(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, shape, cut string
	}{
		{"Success: combined cleanup verified after reply loss", "both", "applied"},
		{"Success: writer-only cleanup verified after reply loss", "writer", "applied"},
		{"Success: ticket-only cleanup verified after reply loss", "ticket", "applied"},
		{"Error: dropped writer-only removal", "writer", "drop"},
		{"Error: dropped combined removal", "both", "drop"},
		{"Error: dropped ticket-only removal", "ticket", "drop"},
		{"Error: definite unsent combined removal", "both", "unsent"},
		{"Error: ticket-only removal requires a proven terminal", "ticket", "unproven"},
		{"Error: section budget expires after terminal send and before combined cleanup", "both", "budget"},
		{"Error: lost combined cleanup acknowledged by neither reply nor readback", "both", "readback"},
		{"Error: late writer-only removal still holds its gate", "writer", "late"},
		{"Error: late writer-only removal after its gate expires", "writer", "expire"},
		{"Error: late ticket-only clear still holds its gate", "ticket", "late"},
		{"Error: late ticket-only clear after its gate expires", "ticket", "expire"},
		{"Error: late combined removal still holds its gate", "both", "late"},
		{"Error: late combined removal after its gate expires", "both", "expire"},
	}
	for _, test := range tests {
		ctx := t.Context()
		x := pcWriter(t)
		e := x.e
		installed, _ := e.fb.object(crRegistry)
		var enrollment storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &enrollment)
		history := catalog.ProbeCleanupHistory(enrollment.Registrations[0], enrollment.Reservation)
		var conditions []blob.ETag
		for _, put := range cwWrites(e.fb.events(), e.fb.on(fakePut, crRegistry)) {
			if put.Request.IfMatch != "" {
				conditions = append(conditions, put.Request.IfMatch)
			}
		}
		if len(conditions) != 2 {
			t.Fatal("expected ticket installation and writer insertion")
		}
		// The initial fixture seed is not a conditional replacement. Take each original request's own
		// condition, not the current ETag of a different target or a later GET.
		ticketVersion, insertVersion := conditions[0], conditions[1]
		cause := errors.ErrInvalidArgument(ctx, errors.New("worker refused transaction"))
		release := func() error {
			return x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause})
		}
		if test.shape == "ticket" {
			if err := release(); err != nil {
				t.Fatal(err)
			}
		}
		status := rtTxRel(x.id.Transaction, "status.pb")
		startStatus, _ := e.fb.object(status)
		start, ok := e.fb.object(crRegistry)
		if !ok {
			t.Fatal("missing registry")
		}
		mark := len(e.fb.events())
		statusCount := func(want int) {
			t.Helper()
			if got := len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, status))); got != want {
				t.Fatalf("%s: sent %d status replacements, want %d", test.name, got, want)
			}
		}
		if test.cut == "unproven" {
			var terminal storage.StatusRecord
			ocDecode(t, e, status, &terminal)
			fence := terminal.Attempts[0].FenceEvidence
			var pointer storage.CurrentRecord
			if err := proto.Unmarshal(fence.PointerBytes, &pointer); err != nil || pointer.GetGenesis() == nil {
				t.Fatalf("%s: expected genesis pointer in fence: %v", test.name, err)
			}
			// A structurally consistent fence still needs proof against the immutable snapshot bytes.
			fence.Ancestry[0].Sha256 = sha([]byte("substituted base"))
			pointer.GetGenesis().SnapshotSha256 = fence.Ancestry[0].Sha256
			fence.PointerBytes = chMarshal(t, &pointer)
			fence.PointerSha256 = sha(fence.PointerBytes)
			e.fb.seed(status, chMarshal(t, &terminal))
			err := x.p.s.ReleaseReservation(ctx, x.ticket)
			statusCount(0)
			after, _ := e.fb.object(crRegistry)
			lane, _ := e.fb.object("control/publication")
			head, _ := e.fb.object("catalog/current.pb")
			if diff := rcCheckErr(err, true, errors.TypeCorruptMetadata, rcPermanent); diff != "" ||
				len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 || start.ETag != after.ETag ||
				!lane.Leased || head.Leased || after.Leased {
				t.Fatalf("%s: unproven terminal cleared or lost the ticket: %s", test.name, diff)
			}
			continue
		}
		if test.cut == "budget" {
			terminal := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, status), Hold: true})
			call := chGo(ctx, func() error { return x.p.s.ReleaseReservation(ctx, x.ticket) })
			terminal.InFlight()
			applied := terminal.Apply()
			e.fb.clock.Advance(11 * time.Second) // The section has 10 seconds, the registry lease 15.
			gate, _ := e.fb.object(crRegistry)
			head, _ := e.fb.object("catalog/current.pb")
			terminal.Respond(fakeAnswered)
			err := call.wait(t)
			statusCount(1)
			after, _ := e.fb.object(crRegistry)
			if diff := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" ||
				applied.Status/100 != 2 || !head.Leased || !gate.Leased || after.ETag != start.ETag ||
				!bytes.Equal(start.Data, after.Data) || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
				t.Fatalf("%s: cleanup must not start outside its section budget: %s", test.name, diff)
			}
			continue
		}
		if test.cut == "unsent" {
			e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Unsent: fakeNoConnection})
			err := x.p.s.ReleaseReservation(ctx, x.ticket)
			statusCount(1)
			after, _ := e.fb.object(crRegistry)
			gate, _ := e.fb.object("catalog/current.pb")
			lane, _ := e.fb.object("control/publication")
			if diff := rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" ||
				len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 || after.ETag != start.ETag ||
				!bytes.Equal(start.Data, after.Data) || after.Leased || gate.Leased || !lane.Leased {
				t.Fatalf("%s: definite refusal changed the registry, dropped the lane or retained a section lease: %s", test.name, diff)
			}
			continue
		}
		held := e.fb.arm(fakeFault{Match: e.fb.on(fakePut, crRegistry), Hold: true})
		call := chGo(ctx, func() error {
			if test.shape == "writer" {
				return release()
			}
			return x.p.s.ReleaseReservation(ctx, x.ticket)
		})
		req := held.InFlight()
		current, _ := e.fb.object(crRegistry)
		pointer, _ := e.fb.object("catalog/current.pb")
		events := e.fb.events()[mark:]
		if !pointer.Leased || !acquiredWriterFence(e, events, "catalog/current.pb", req.Client, pointer.Lease) {
			t.Fatalf("%s: cleanup outside the caller's paired section", test.name)
		}
		atCleanup, _ := e.fb.object(status)
		statusWrites := cwWrites(events, e.fb.on(fakePut, status))
		if test.shape == "ticket" {
			if len(statusWrites) != 0 || startStatus.ETag != atCleanup.ETag || !bytes.Equal(startStatus.Data, atCleanup.Data) {
				t.Fatalf("%s: ticket-only clearance rewrote the terminal status", test.name)
			}
		} else {
			if len(statusWrites) != 1 || statusWrites[0].Request.IfMatch != startStatus.ETag || statusWrites[0].Request.Client != req.Client {
				t.Fatalf("%s: cleanup did not follow one status replacement", test.name)
			}
			applied, ok := cwApplied(events, statusWrites[0])
			if !ok || applied.Status/100 != 2 || applied.ETag != atCleanup.ETag {
				t.Fatalf("%s: terminal not already applied at registry send", test.name)
			}
			var terminal storage.StatusRecord
			if err := proto.Unmarshal(atCleanup.Data, &terminal); err != nil || len(terminal.Attempts) != 1 {
				t.Fatalf("%s: invalid terminal at cleanup: %v", test.name, err)
			}
			a := terminal.Attempts[0]
			fence := a.GetFenceEvidence()
			leased, read := false, false
			for _, ev := range events {
				if ev.Kind != fakeApplied || ev.Request.Client != req.Client || ev.Status/100 != 2 || ev.Seq >= statusWrites[0].Seq {
					continue
				}
				if e.fb.on(fakeAcquire, "catalog/current.pb")(ev.Request) && ev.Request.Lease == pointer.Lease {
					leased = true
				}
				if leased && e.fb.on(fakeGet, "catalog/current.pb")(ev.Request) && ev.ETag == pointer.ETag {
					read = true
				}
			}
			if a.Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED || fence.GetLeaseId() != uuid.UUID(pointer.Lease).String() ||
				fence.GetPointerEtag() != string(pointer.ETag) || !bytes.Equal(fence.GetPointerBytes(), pointer.Data) ||
				!read || !proto.Equal(fence.ObservedAt, a.UpdatedAt) {
				t.Fatalf("%s: terminal did not retain this cleanup's actual pointer fence", test.name)
			}
			if test.shape == "writer" && !proto.Equal(a.Reason, errors.Details(cause)) ||
				test.shape == "both" && errors.Type(a.GetReason().GetKind()) != errors.TypeCanceled {
				t.Fatalf("%s: incorrect terminal reason", test.name)
			}
		}
		var before, next storage.LifetimesRecord
		if proto.Unmarshal(start.Data, &before) != nil || proto.Unmarshal(req.body, &next) != nil ||
			!current.Leased || current.Lease != req.Lease || !acquiredWriterFence(e, e.fb.events()[mark:], crRegistry, req.Client, req.Lease) ||
			req.IfMatch != start.ETag || req.Digest != sha256.Sum256(req.body) || req.Size != int64(len(req.body)) {
			t.Fatalf("%s: wrong registry condition, lease or body", test.name)
		}
		if before.Reservation.GetTicketId() != x.ticket.ID || test.shape == "ticket" && len(before.Registrations) != 0 ||
			test.shape != "ticket" && (len(before.Registrations) != 1 || before.Registrations[0].Id != x.pinned.Registration.ID.String()) {
			t.Fatalf("%s: wrong cleanup predecessor", test.name)
		}
		before.Revision++
		before.Registrations = nil
		if test.shape != "writer" {
			before.Reservation = nil
		}
		if !proto.Equal(&before, &next) {
			t.Fatalf("%s: wrong cleanup replacement", test.name)
		}
		peer := e.open().s
		frames := [3][]byte{installed.Data, nil, req.body}
		versions := [3]blob.ETag{insertVersion, installed.ETag, ""}
		wantKind := catalog.ProbeCombinedClear
		switch test.shape {
		case "writer":
			wantKind = catalog.ProbeWriterRemoval
		case "ticket":
			frames[1], versions[2], wantKind = start.Data, req.IfMatch, catalog.ProbeTicketClear
		}
		observe := func(want bool) {
			t.Helper()
			current, _ := e.fb.object(crRegistry)
			since := len(e.fb.events())
			kind, tag, err := history.ProbeObserve(ctx, peer, catalog.ProbeCleanupTrace{
				Bodies: frames, Ticket: []blob.ETag{ticketVersion}, Steps: versions})
			j := ocSince(e, since)
			if diff := rcCheckErr(err, !want, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" ||
				want && (tag != current.ETag || kind != wantKind) || !want && (tag != "" || kind != 0) ||
				len(j) != 1 || j.count(fakeGet, e.fb.on(fakeGet, crRegistry)) != 1 {
				t.Fatalf("%s: registry observation %d/%q, want confirmed %t: %s", test.name, kind, tag, want, diff)
			}
		}
		observe(false)
		checkApply := func(win bool) {
			t.Helper()
			ev := held.Apply()
			end, _ := e.fb.object(crRegistry)
			if win && (ev.Status/100 != 2 || ev.ETag != end.ETag || start.ETag == end.ETag || !bytes.Equal(end.Data, req.body)) ||
				!win && (ev.Status != 412 || ev.Code != "LeaseNotPresentWithBlobOperation" || start.ETag != end.ETag || !bytes.Equal(end.Data, start.Data)) {
				t.Fatalf("%s: unexpected cleanup application: status %d/%s", test.name, ev.Status, ev.Code)
			}
		}
		if test.cut == "applied" || test.cut == "readback" {
			checkApply(true)
		}
		if test.cut == "readback" {
			e.fb.arm(fakeFault{Match: e.fb.on(fakeGet, crRegistry), Unsent: fakeNoConnection})
		}
		if test.cut == "drop" {
			held.Respond(fakeDropped)
		} else {
			held.Respond(fakeLost)
		}
		if diff := rcCheckErr(call.wait(t), test.cut != "applied", errors.TypeIndeterminateCommit, rcRetryable); diff != "" {
			t.Fatalf("%s: release: %s", test.name, diff)
		}
		lane, _ := e.fb.object("control/publication")
		gate, _ := e.fb.object(crRegistry)
		head, _ := e.fb.object("catalog/current.pb")
		if gate.Leased != (test.cut != "applied") || head.Leased != (test.cut != "applied") ||
			lane.Leased != (test.cut != "applied" || test.shape == "writer") {
			t.Fatalf("%s: gate/pointer/lane retention %t/%t/%t", test.name, gate.Leased, head.Leased, lane.Leased)
		}
		terminal, _ := e.fb.object(status)
		peerMark := len(e.fb.events())
		res, err := e.open().s.ResolveTransaction(ctx, x.id.Transaction)
		if err != nil || res.Type() != model.TransactionResultTypeUncommitted || cwReadsOnly(e.fb.events()[peerMark:]) != nil {
			t.Fatalf("%s: fresh resolution changed cleanup or did not verify terminal: %v", test.name, err)
		}
		target, _ := e.fb.object(crRegistry)
		if test.cut != "applied" && test.cut != "readback" && (target.ETag != start.ETag || !bytes.Equal(target.Data, start.Data)) {
			t.Fatalf("%s: unresolved send changed registry", test.name)
		}
		if test.cut == "readback" && (target.ETag == start.ETag || !bytes.Equal(target.Data, req.body)) {
			t.Fatalf("%s: lost readback did not preserve the already-applied bytes", test.name)
		}
		if test.cut == "expire" {
			e.fb.clock.Advance(current.LeaseUntil.Sub(e.fb.clock.Now()) + time.Nanosecond)
			if head, _ := e.fb.object("catalog/current.pb"); !head.Leased {
				t.Fatalf("%s: gate expiry control also expired the pointer lease", test.name)
			}
		}
		if test.cut == "late" || test.cut == "expire" {
			checkApply(test.cut == "late")
		}
		observe(test.cut == "applied" || test.cut == "readback" || test.cut == "late")
		end, _ := e.fb.object(status)
		statusCount(len(statusWrites))
		if len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 1 || terminal.ETag != end.ETag || !bytes.Equal(terminal.Data, end.Data) {
			t.Fatalf("%s: unexpected registry replay or status change", test.name)
		}
		if test.cut == "readback" {
			// The clear landed. A separate holder call after the old section expires must observe the
			// registry before forgetting the ticket, without replaying either conditional replacement.
			e.fb.clock.Advance(time.Minute + time.Second)
			retry := len(e.fb.events())
			err := x.p.s.ReleaseReservation(ctx, x.ticket)
			if err != nil || ocSince(e, retry).count(fakeGet, e.fb.on(fakeGet, crRegistry)) == 0 ||
				len(cwWrites(e.fb.events()[retry:], func(fakeRequest) bool { return true })) != 0 {
				t.Fatalf("%s: repeated holder call forgot the ambiguous ticket or replayed a write: %v", test.name, err)
			}
		}
	}
}
