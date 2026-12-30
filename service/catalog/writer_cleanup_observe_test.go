package catalog_test

import (
	"fmt"
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestWriterCleanupObservation checks a ticket-only clear against an actual chain with a pre-insertion renewal
// and separate writer removal. Substituted conditions and missing intermediate evidence are fixture controls,
// not examples of honest producer reuse. Only a valid trace may reach the single registry read.
func TestWriterCleanupObservation(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newRCEnv(t, rcOptions{})
	x := pcReserve(t, e, e.open())
	var initial storage.LifetimesRecord
	ocDecode(t, e, crRegistry, &initial)
	e.fb.clock.Advance(6 * time.Second)
	var err error
	if x.ticket, err = x.p.s.RenewReservation(ctx, x.ticket); err != nil {
		t.Fatal(err)
	}
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Reservation: &x.ticket, Deadline: e.fb.clock.Now().Add(3 * time.Minute)})
	var enrollment storage.LifetimesRecord
	ocDecode(t, e, crRegistry, &enrollment)
	h := catalog.ProbeCleanupHistory(enrollment.Registrations[0], enrollment.Reservation)
	installed, _ := e.fb.object(crRegistry)
	cause := errors.ErrInvalidArgument(ctx, errors.New("stop"))
	if err := x.p.s.Release(ctx, catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: cause}); err != nil {
		t.Fatal(err)
	}
	removed, _ := e.fb.object(crRegistry)
	s := e.open().s
	var history []blob.ETag
	var previous blob.ETag
	events := e.fb.events()
	for _, ev := range cwWrites(events, e.fb.on(fakePut, crRegistry)) {
		land, ok := cwApplied(events, ev)
		if !ok || land.Status/100 != 2 || ev.Request.IfMatch != previous || !land.ETag.Valid() || previous == land.ETag {
			t.Fatal("registry requests did not form an acknowledged chain")
		}
		if previous != "" {
			history = append(history, previous)
		}
		previous = land.ETag
	}
	if len(history) != 4 || previous != removed.ETag {
		t.Fatal("expected writer-only removal after exactly one ticket renewal")
	}
	observation := catalog.ProbeCleanupTrace{Bodies: [3][]byte{installed.Data, nil, removed.Data},
		Ticket: history[:2], Steps: [3]blob.ETag{history[2], history[3], ""}}
	for i := -1; i < len(history); i++ {
		trace := observation
		tags := slices.Clone(history)
		if i >= 0 {
			tags[i] = removed.ETag
		}
		trace.Ticket, trace.Steps = tags[:2], [3]blob.ETag{tags[2], tags[3], ""}
		kind, tag, err := h.ProbeObserve(ctx, s, trace)
		if diff := rcCheckErr(err, i >= 0, errors.TypeTemporaryUnavailable, rcRetryable); diff != "" ||
			i < 0 && (kind != catalog.ProbeWriterRemoval || tag != removed.ETag) || i >= 0 && (kind != 0 || tag != "") {
			t.Fatalf("writer-only observation, substituted index %d: %v %q %s", i, kind, tag, diff)
		}
	}
	if err := x.p.s.ReleaseReservation(ctx, x.ticket); err != nil {
		t.Fatal(err)
	}
	cleared, _ := e.fb.object(crRegistry)
	var conditions []blob.ETag
	for _, ev := range cwWrites(e.fb.events(), e.fb.on(fakePut, crRegistry)) {
		if ev.Request.IfMatch != "" {
			conditions = append(conditions, ev.Request.IfMatch)
		}
	}
	if len(conditions) != 5 || conditions[3] != installed.ETag || conditions[4] != removed.ETag {
		t.Fatal("expected ticket installation, renewal, insertion, removal and clearance conditions")
	}
	if kind, tag, err := h.ProbeObserve(ctx, s, observation); kind != 0 || tag != "" ||
		rcCheckErr(err, true, errors.TypeTemporaryUnavailable, rcRetryable) != "" {
		t.Fatalf("superseded writer-only removal: %v %q %v", kind, tag, err)
	}
	tests := []struct {
		name string
		old  int
		want errors.Type
		gets int
	}{
		{"Success: fresh version after separate writer and ticket removal", -1, 0, 1},
		{"Error: clear read at original ticket condition", 0, errors.TypeTemporaryUnavailable, 1},
		{"Error: clear read at renewal condition", 1, errors.TypeTemporaryUnavailable, 1},
		{"Error: clear read at insertion condition", 2, errors.TypeTemporaryUnavailable, 1},
		{"Error: clear read at removal condition", 3, errors.TypeTemporaryUnavailable, 1},
		{"Error: clear read at clear condition", 4, errors.TypeTemporaryUnavailable, 1},
		{"Error: missing ticket conditions", -1, errors.TypeInvalidArgument, 0},
		{"Success: at most sixteen pre-insertion renewals", -1, 0, 1},
		{"Error: excess pre-insertion renewals", -1, errors.TypeInvalidArgument, 0},
		{"Error: stale pre-renewal ticket", -1, errors.TypeUnsupportedOperation, 0},
		{"Error: malformed installed frame", -1, errors.TypeCorruptMetadata, 0},
		{"Error: weak removal condition", -1, errors.TypeInvalidArgument, 0},
		{"Error: duplicated ticket and clear condition", -1, errors.TypeInvalidArgument, 0},
		{"Error: clear lacks its own condition", -1, errors.TypeInvalidArgument, 0},
		{"Error: clear lacks its intermediate body", -1, errors.TypeInvalidArgument, 0},
		{"Error: ticket without a prior writer removal", -1, errors.TypeUnsupportedOperation, 0},
		{"Error: malformed intermediate body", -1, errors.TypeInvalidArgument, 0},
		{"Error: clear cannot also serve as its own writer removal", -1, errors.TypeUnsupportedOperation, 0},
		{"Error: final body not the ticket-only edit", -1, errors.TypeInvalidArgument, 0},
	}
	for _, test := range tests {
		b := [3][]byte{installed.Data, removed.Data, cleared.Data}
		c := slices.Clone(conditions)
		if test.old >= 0 {
			c[test.old] = cleared.ETag
		}
		tags, v := c[:2], [3]blob.ETag{c[2], c[3], c[4]}
		hist := h
		switch test.name {
		case "Success: at most sixteen pre-insertion renewals", "Error: excess pre-insertion renewals":
			tags = slices.Clone(tags)
			for i := range 15 {
				tags = append(tags, blob.ETag(fmt.Sprintf(`"synthetic-%d"`, i)))
			}
			if test.want != 0 {
				tags = append(tags, `"excess"`)
			}
		case "Error: malformed installed frame":
			b[0] = []byte{0xff}
		case "Error: stale pre-renewal ticket":
			hist = catalog.ProbeCleanupHistory(enrollment.Registrations[0], initial.Reservation)
		case "Error: missing ticket conditions":
			tags = nil
		case "Error: weak removal condition":
			v[1] = `W/"1"`
		case "Error: duplicated ticket and clear condition":
			v[2] = tags[1]
		case "Error: clear lacks its own condition":
			v[2] = ""
		case "Error: clear lacks its intermediate body":
			b[1] = nil
		case "Error: ticket without a prior writer removal":
			b[0], b[1], v[2] = removed.Data, nil, ""
		case "Error: malformed intermediate body":
			b[1] = []byte{0xff}
		case "Error: clear cannot also serve as its own writer removal":
			b[0], b[1] = removed.Data, cleared.Data
		case "Error: final body not the ticket-only edit":
			b[2] = removed.Data
		}
		mark := len(e.fb.events())
		kind, tag, err := hist.ProbeObserve(ctx, s, catalog.ProbeCleanupTrace{Bodies: b, Ticket: tags, Steps: v})
		j := ocSince(e, mark)
		perm := rcPermanent
		if test.want == errors.TypeTemporaryUnavailable {
			perm = rcRetryable
		}
		if diff := rcCheckErr(err, test.want != 0, test.want, perm); diff != "" ||
			err != nil && (tag != "" || kind != 0) || err == nil && (tag != cleared.ETag || kind != catalog.ProbeTicketClear) ||
			len(j) != test.gets || j.count(fakeGet, e.fb.on(fakeGet, crRegistry)) != test.gets {
			t.Errorf("%s: kind %d, tag %q, journal %v: %s", test.name, kind, tag, j, diff)
		}
	}
}
