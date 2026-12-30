package catalog_test

import (
	"crypto/sha256"
	"math"
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// TestWriterCleanupStore compares prospective registry cleanup sizes to real Store releases over the fake control
// provider. The fixture plants a registry revision while the ticket is installed so separate and combined clears
// encode at opposite sides of a revision-width boundary. There is no intervening renewal or unrelated change.
func TestWriterCleanupStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		separate bool
	}{
		{"Success: writer removed before ticket clearance", true},
		{"Success: holder releases writer and ticket together", false},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		x := pcReserve(t, e, e.open())
		cursor, err := x.p.s.Pin(ctx, catalog.PinArgs{Kind: catalog.PinCursor, Deadline: e.fb.clock.Now().Add(3 * time.Minute),
			Principal: x.principal, Credential: e.access.credential(x.principal)})
		if err != nil {
			t.Fatalf("%s: independent cursor: %v", test.name, err)
		}
		var ticket storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &ticket)
		if len(ticket.Registrations) != 1 || ticket.Registrations[0].Id != cursor.Registration.ID.String() {
			t.Fatalf("%s: missing independent cursor", test.name)
		}
		ticket.Revision = 125
		raw, err := proto.Marshal(&ticket)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(crRegistry, raw)
		want, err := catalog.ProbeWriterCleanup(ctx, raw)
		if err != nil || want[1] != want[2]+1 {
			t.Fatalf("%s: wrong prospective boundary sizes: %v, %v", test.name, want, err)
		}
		x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Reservation: &x.ticket, Deadline: e.fb.clock.Now().Add(3 * time.Minute)})
		current, _ := e.fb.object(crRegistry)
		var installed storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &installed)
		var writer *storage.Registration
		for _, row := range installed.Registrations {
			if row.Id == x.pinned.Registration.ID.String() {
				writer = row
			}
		}
		if test.separate {
			checkWriterCleanupRefusals(t, &installed, writer)
		}
		mark := len(e.fb.events())
		var replacements [][]byte
		if test.separate {
			cause := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, errors.New("test writer stopped"))
			if err := x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
				t.Fatalf("%s: release writer: %v", test.name, err)
			}
			removed, _ := e.fb.object(crRegistry)
			replacements = append(replacements, removed.Data)
		}
		if err := x.p.s.ReleaseReservation(ctx, x.ticket); err != nil {
			t.Fatalf("%s: release ticket: %v", test.name, err)
		}
		cleared, _ := e.fb.object(crRegistry)
		replacements = append(replacements, cleared.Data)
		events := e.fb.events()[mark:]
		puts := cwWrites(events, e.fb.on(fakePut, crRegistry))
		sizes := want[2:]
		if test.separate {
			sizes = want[:2]
		}
		if len(puts) != len(sizes) {
			t.Fatalf("%s: got %d registry writes, want %d", test.name, len(puts), len(sizes))
		}
		tag, priorBody := current.ETag, current.Data
		for i, put := range puts {
			ev, ok := cwApplied(events, put)
			body := replacements[i]
			if !ok || ev.Status/100 != 2 || ev.ETag == tag || put.Request.IfMatch != tag || put.Request.Size != sizes[i] || put.Request.Digest != sha256.Sum256(body) {
				t.Fatalf("%s: registry write %d: %v, applied %v; want %d bytes against %s", test.name, i, put, ev, sizes[i], tag)
			}
			tag = ev.ETag
			kind, err := catalog.ProbeCleanupEdit(ctx, writer, installed.Reservation, priorBody, body)
			if err != nil || !test.separate && kind != catalog.ProbeCombinedClear ||
				test.separate && (i == 0 && kind != catalog.ProbeWriterRemoval || i == 1 && kind != catalog.ProbeTicketClear) {
				t.Fatalf("%s: wrong classification of registry PUT %d: %v, %v", test.name, i, kind, err)
			}
			// A second valid edit removing the cursor cannot piggyback on any funded writer cleanup.
			var altered storage.LifetimesRecord
			if err := proto.Unmarshal(body, &altered); err != nil || len(altered.Registrations) != 1 {
				t.Fatalf("%s: cleanup did not retain the cursor: %v", test.name, err)
			}
			altered.Registrations = nil
			kind, err = catalog.ProbeCleanupEdit(ctx, writer, installed.Reservation, priorBody, chMarshal(t, &altered))
			if diff := rcCheckErr(err, true, errors.TypeInvalidArgument, rcPermanent); diff != "" || kind != 0 {
				t.Fatalf("%s: accepted removal of unrelated cursor: %v, %s", test.name, kind, diff)
			}
			priorBody = body
		}
		var final storage.LifetimesRecord
		ocDecode(t, e, crRegistry, &final)
		if final.Reservation != nil || len(final.Registrations) != 1 || !proto.Equal(ticket.Registrations[0], final.Registrations[0]) ||
			final.Revision != 126+uint64(len(puts)) {
			t.Fatalf("%s: wrong final registry: %v", test.name, &final)
		}
		if err := x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: cursor.Registration}); err != nil {
			t.Fatalf("%s: release independent cursor: %v", test.name, err)
		}
	}
}

// checkWriterCleanupRefusals independently substitutes the evidence, predecessor or proposed writer removal.
// In particular a padded body has the expected meaning but not the measured replacement's byte cost.
func checkWriterCleanupRefusals(t *testing.T, installed *storage.LifetimesRecord, writer *storage.Registration) {
	t.Helper()
	tests := []struct {
		name string
		want errors.Type
	}{
		{"Error: changed ticket", errors.TypeUnsupportedOperation},
		{"Error: changed writer", errors.TypeUnsupportedOperation},
		{"Error: attempt alias", errors.TypeUnsupportedOperation},
		{"Error: writer ID on another transaction", errors.TypeUnsupportedOperation},
		{"Error: unrelated closed row", errors.TypeUnsupportedOperation},
		{"Error: exhausted revision", errors.TypeUnsupportedOperation},
		{"Error: absent writer and ticket kept", errors.TypeInvalidArgument},
		{"Error: remove unrelated cursor instead of absent writer's ticket", errors.TypeInvalidArgument},
		{"Error: skipped revision", errors.TypeInvalidArgument},
		{"Error: padded replacement", errors.TypeInvalidArgument},
		{"Error: malformed predecessor", errors.TypeCorruptMetadata},
		{"Error: malformed proposal", errors.TypeInvalidArgument},
		{"Error: nil ticket", errors.TypeInvalidArgument},
		{"Error: different transaction", errors.TypeInvalidArgument},
		{"Error: different holder incarnation", errors.TypeInvalidArgument},
		{"Error: reader row", errors.TypeInvalidArgument},
		{"Error: closing writer", errors.TypeInvalidArgument},
		{"Error: second attempt", errors.TypeUnsupportedOperation},
		{"Error: second writer attempt under first ticket", errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		prior := proto.Clone(installed).(*storage.LifetimesRecord)
		w := proto.Clone(writer).(*storage.Registration)
		ticket := proto.Clone(prior.Reservation).(*storage.Reservation)
		i := slices.IndexFunc(prior.Registrations, func(g *storage.Registration) bool { return g.Id == w.Id })
		switch test.name {
		case "Error: changed ticket":
			ticket.ExpiresAt.Seconds++
		case "Error: changed writer":
			w.ExpiresAt.Seconds++
		case "Error: attempt alias":
			w.Id = "ffffffff-ffff-4fff-bfff-ffffffffffff"
		case "Error: writer ID on another transaction":
			prior.Registrations[i].Attempt.TransactionId = sha([]byte("other transaction"))
		case "Error: unrelated closed row":
			prior.Registrations[1-i].State = storage.RegistrationState_REGISTRATION_STATE_CLOSED
		case "Error: exhausted revision":
			prior.Revision = math.MaxUint64
		case "Error: absent writer and ticket kept", "Error: remove unrelated cursor instead of absent writer's ticket":
			prior.Registrations = slices.Delete(prior.Registrations, i, i+1)
		case "Error: nil ticket":
			ticket = nil
		case "Error: different transaction":
			w.Attempt.TransactionId = sha([]byte("other transaction"))
			prior.Registrations[i] = w
		case "Error: second writer attempt under first ticket":
			w.Attempt.AttemptId = 2
			prior.Registrations[i] = w
		case "Error: second attempt":
			ticket.AttemptId, w.Attempt.AttemptId = 2, 2
			prior.Reservation, prior.Registrations[i] = ticket, w
		case "Error: different holder incarnation":
			w.Incarnation = "6f1c2a3b-4d5e-4f60-8a7b-9c0d1e2f3a4b"
			prior.Registrations[i] = w
		case "Error: reader row":
			w.Kind = storage.RegistrationKind_REGISTRATION_KIND_READER
			prior.Registrations[i] = w
		case "Error: closing writer":
			w.State = storage.RegistrationState_REGISTRATION_STATE_CLOSING
			prior.Registrations[i] = w
		}
		start := chMarshal(t, prior)
		if test.name == "Error: attempt alias" || test.name == "Error: writer ID on another transaction" {
			// Without the matching alias check, this would be mistaken for a ticket-only clear.
			prior.Reservation = nil
		} else if test.name == "Error: remove unrelated cursor instead of absent writer's ticket" {
			prior.Registrations = nil
		} else {
			prior.Registrations = slices.DeleteFunc(prior.Registrations, func(g *storage.Registration) bool { return g.Id == writer.Id })
		}
		prior.Revision++
		if test.name == "Error: skipped revision" {
			prior.Revision++
		}
		body := chMarshal(t, prior)
		switch test.name {
		case "Error: malformed predecessor":
			start = []byte{0xff}
		case "Error: malformed proposal":
			body = []byte{0xff}
		case "Error: padded replacement":
			body = protowire.AppendVarint(protowire.AppendTag(body, 2, protowire.VarintType), prior.Revision)
		}
		got, err := catalog.ProbeCleanupEdit(t.Context(), w, ticket, start, body)
		if diff := rcCheckErr(err, true, test.want, rcPermanent); diff != "" || got != 0 {
			t.Errorf("%s: classification %v: %s", test.name, got, diff)
		}
	}
}
