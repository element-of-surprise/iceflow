package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"math"
	"strings"
	"testing"
	"time"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestWriterTerminalProjection exercises the predecessor and evidence refusals independently of provider capacity.
// The final representable revision may be spent on termination; it must never wrap or fund a second termination.
func TestWriterTerminalProjection(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	x := pcWriter(t)
	var prior storage.StatusRecord
	ocDecode(t, x.e, rtTxRel(x.id.Transaction, "status.pb"), &prior)
	cause := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, errors.New("stop"))
	if err := x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
		t.Fatal(err)
	}
	var ended storage.StatusRecord
	ocDecode(t, x.e, rtTxRel(x.id.Transaction, "status.pb"), &ended)
	tests := []struct {
		name, change string
		wantErr      bool
	}{
		{"Success: final revision is available for terminal", "last", false},
		{"Error: no revision remains", "wrap", true},
		{"Error: malformed predecessor bytes", "malformed", true},
		{"Error: terminal already recorded", "ended", true},
		{"Error: executing but no longer NEW", "executing", true},
		{"Error: another active attempt", "second", true},
		{"Error: durable read not a writer", "read", true},
		{"Error: no observed fence", "fence", true},
		{"Error: fence without observation time", "time", true},
		{"Error: fence without ancestry", "ancestry", true},
		{"Error: no stop reason", "reason", true},
	}
	for _, test := range tests {
		r, fence, reason := proto.CloneOf(&prior), proto.CloneOf(ended.Attempts[0].FenceEvidence), errors.Details(cause)
		switch test.change {
		case "last":
			r.Revision = math.MaxUint64 - 1
		case "wrap":
			r.Revision = math.MaxUint64
		case "ended":
			r = proto.CloneOf(&ended)
		case "executing":
			r.Attempts[0].Phase = storage.AttemptPhase_ATTEMPT_PHASE_EXECUTING
		case "second":
			r.Attempts[0].AttemptId = 2
			*r.ActiveAttempt = 2
		case "read":
			r.ExecutionMode = storage.ExecutionMode_EXECUTION_MODE_READ_ONLY
		case "fence":
			fence = nil
		case "time":
			fence.ObservedAt = nil
		case "ancestry":
			fence.Ancestry = nil
		case "reason":
			reason = nil
		}
		before, err := proto.Marshal(r)
		if err != nil {
			t.Fatal(err)
		}
		if test.change == "malformed" {
			before = []byte{0xff}
		}
		body, err := catalog.ProbeWriterTerminal(ctx, before, fence, reason)
		// Exhaustion is a corrupt predecessor; an ineligible phase is unsupported, not malformed fence evidence.
		wantKind := errors.TypeUnsupportedOperation
		switch test.change {
		case "wrap", "malformed":
			wantKind = errors.TypeCorruptMetadata
		case "time", "fence", "reason", "ancestry":
			wantKind = errors.TypeInvalidArgument
		}
		if diff := rcCheckErr(err, test.wantErr, wantKind, rcPermanent); diff != "" || (body == nil) != test.wantErr {
			t.Errorf("%s: projected %d bytes: %s", test.name, len(body), diff)
		} else if !test.wantErr {
			want := proto.CloneOf(&ended)
			want.Revision = math.MaxUint64
			var got storage.StatusRecord
			if err := proto.Unmarshal(body, &got); err != nil || !proto.Equal(want, &got) {
				t.Errorf("%s: expected actual terminal apart from its revision: %v", test.name, err)
			}
		}
	}
}

// TestWriterTerminalRoom measures a first writer's actual fenced terminal status over the fake control provider.
// A deliberately large caller-supplied typed reason makes the status exceed the old receipt bound even at
// unchanged head; a planted child separately exercises a two-link fence. No limited-provider funding is tested.
func TestWriterTerminalRoom(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                  string
		nodeBytes             int
		overReceipt, overRoot bool
		moved                 bool
	}{
		{"Success: compact reason produces a receipt smaller than the v1 byte bound", 6, false, false, false},
		{"Success: compact reason after an unrelated child requires two ancestry links", 6, false, false, true},
		{"Success: large reason makes the terminal exceed the v1 receipt bound", catalog.ProbeFailureLimit, true, false, false},
		{"Success: large reason makes the terminal exceed an entire v1 record", catalog.ProbeProviderRecordLimit, true, true, false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		x := pcReserve(t, e, e.open())
		x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Reservation: &x.ticket, Deadline: e.fb.clock.Now().Add(3 * time.Minute)})
		status := rtTxRel(x.id.Transaction, "status.pb")
		prior, ok := e.fb.object(status)
		if !ok || len(prior.Data) >= catalog.ProbeFailureLimit {
			t.Fatalf("%s: expected compact NEW status", test.name)
		}
		redirect := &pb.WriteRedirect{Table: &pb.TableIdentifier{Namespace: "sales", Name: "orders"}, Owner: &pb.Owner{
			NodeId: strings.Repeat("x", test.nodeBytes), ProcessIncarnation: uuid.New().String(), Generation: uuid.New().String(), ReplicaId: 2, Endpoint: "node-b:7000",
		}}
		cause := errors.ErrWriteRedirect(ctx, redirect, errors.New("fixture worker stopped"))
		head, links := x.intent.Base.SnapshotId, 1
		if test.moved {
			// Plant an unrelated valid successor; this fixture does not admit a second concurrent publisher.
			var base storage.SnapshotRecord
			ocDecode(t, e, "catalog/snapshots/"+head+".pb", &base)
			w := ocWriter{t: t, e: e, generation: base.GetGenesis().GetClusterGeneration(), genRecord: base.GetGenesis().GetGenerationRecord()}
			head, links = w.other(x.intent.Base), 2
		}
		pointer, ok := e.fb.object("catalog/current.pb")
		if !ok {
			t.Fatal("missing current pointer")
		}
		mark := len(e.fb.events())
		if err := x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
			t.Fatalf("%s: release: %v", test.name, err)
		}
		last, ok := e.fb.object(status)
		sends := cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, status))
		if !ok || len(sends) != 1 || sends[0].Request.IfMatch != prior.ETag || sends[0].Request.Digest != sha256.Sum256(last.Data) ||
			last.ETag == prior.ETag || sends[0].Request.Size != int64(len(last.Data)) {
			t.Fatalf("%s: wrong terminal CAS", test.name)
		}
		mark = len(e.fb.events())
		seen, err := e.open().s.ProbeWriterObservation(ctx, x.id.Transaction, terminalVersions(t, e, status), prior.Data, last.Data)
		reads := ocSince(e, mark)
		if err != nil || seen != last.ETag || reads.count(fakeGet, e.fb.on(fakeGet, status)) != 1 ||
			reads.count(fakeGet, func(fakeRequest) bool { return true }) != 1 || cwReadsOnly(e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: fresh observation of exact terminal version: %q, %v", test.name, seen, err)
		}
		a := x.attempt()
		projected, err := catalog.ProbeWriterTerminal(ctx, prior.Data, a.GetFenceEvidence(), errors.Details(cause))
		if err != nil || !bytes.Equal(projected, last.Data) {
			t.Fatalf("%s: projected terminal differs from actual Release (%d/%d bytes): %v", test.name, len(projected), len(last.Data), err)
		}
		if a.GetOutcome() != storage.AttemptOutcome_ATTEMPT_OUTCOME_DEFINITIVELY_UNCOMMITTED ||
			!proto.Equal(a.GetReason(), errors.Details(cause)) || !proto.Equal(a.GetReason().GetRedirect(), redirect) ||
			len(a.GetFenceEvidence().GetAncestry()) != links || a.FenceEvidence.Ancestry[0].SnapshotId != head ||
			!proto.Equal(a.FenceEvidence.Ancestry[links-1], x.intent.Base) || a.FenceEvidence.PointerEtag != string(pointer.ETag) ||
			!bytes.Equal(a.FenceEvidence.PointerBytes, pointer.Data) {
			t.Fatalf("%s: expected intact stop reason and observed ancestry", test.name)
		}
		// This is an encoding measurement, not an actual or valid v1 enrollment of a publication terminal.
		receipt := &dispatch.AttemptTerminal{OperationId: uuid.New().String(), IfMatch: string(prior.ETag),
			Body: last.Data, Sha256: last.Digest[:], Observed: true}
		if (proto.Size(receipt) > catalog.ProbeFailureLimit) != test.overReceipt || (len(last.Data) > catalog.ProbeFailureLimit) != test.overReceipt ||
			(len(last.Data) > catalog.ProbeProviderRecordLimit) != test.overRoot {
			t.Fatalf("%s: terminal body/confirmed receipt %d/%d, v1 bound %d", test.name, len(last.Data), proto.Size(receipt), catalog.ProbeFailureLimit)
		}
		var reg storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &reg)
		if len(reg.Registrations) != 0 || reg.Reservation.GetTicketId() != x.ticket.ID {
			t.Fatalf("%s: wrong registry after writer release", test.name)
		}
		mark = len(e.fb.events())
		result, err := e.open().s.ResolveTransaction(ctx, x.id.Transaction)
		if err != nil || result.Type() != model.TransactionResultTypeUncommitted ||
			result.Uncommitted().Reason != pb.ErrorKind(errors.TypeWriteRedirect) || cwReadsOnly(e.fb.events()[mark:]) != nil {
			t.Fatalf("%s: fresh resolution did not verify the stored reason kind: %v %v", test.name, result.Type(), err)
		}
	}
}
