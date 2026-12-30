package catalog

import (
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestWriterInsertion checks a candidate against validated provider evidence, including a real unrelated row in
// the predecessor. It never gives the candidate to a dispatcher or grants room for its upload.
func TestWriterInsertion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change string
		wantErr      bool
	}{
		{"Success: installed ticket and untouched reader", "", false},
		{"Success: latest observed renewal and untouched reader", "renew", false},
		{"Success: exactly enough revisions for individual cleanups", "exact", false},
		{"Error: proposed writer repeats another incarnation's registered ID", "duplicate-id", true},
		{"Error: proposed writer repeats a retired cursor ID", "retired-id", true},
		{"Error: writer ID already selected by another observed durable read intent", "other-intent", true},
		{"Error: writer ID already selected by another pending durable read intent", "pending-other", true},
		{"Success: another observed durable read intent selected a different ID", "distinct-intent", false},
		{"Error: predecessor already binds the same attempt", "bound", true},
		{"Error: no manifest exists", "absent", true},
		{"Error: manifest still awaits confirmation", "pending-manifest", true},
		{"Error: cleared ticket is permanently finished", "clear", true},
		{"Error: an otherwise matching intent and row claim a different ticket holder", "issuer", true},
		{"Error: pending renewal cannot support a writer at the installed bytes", "pending-old", true},
		{"Error: pending renewal cannot support a writer at the renewed bytes", "pending-new", true},
		{"Error: stale installation does not preserve the renewed ticket", "stale", true},
		{"Error: dropping unrelated reader is not an insertion", "remove", true},
		{"Error: editing unrelated reader is not an insertion", "edit", true},
		{"Error: proposed reader is not a writer", "reader", true},
		{"Error: different registration identity", "id", true},
		{"Error: different holder", "holder", true},
		{"Error: different intent digest", "intent", true},
		{"Error: different manifest location", "roots", true},
		{"Error: a manifest alone is insufficient", "no-intent", true},
		{"Error: unobserved intent cannot support writer insertion", "pending", true},
		{"Error: terminal attempt is no longer admitting", "terminal", true},
		{"Error: insertion consumes a revision needed for cleanup", "revision", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, reader: true,
			renew: test.change == "renew" || test.change == "stale" || test.change == "pending-old" || test.change == "pending-new"}
		if test.change == "revision" {
			cfg.revision = math.MaxUint64 - 4
		} else if test.change == "exact" {
			cfg.revision = math.MaxUint64 - 5
		}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		if test.change != "terminal" && test.change != "clear" {
			f.attempt.Terminal = nil
			f.status = f.admitting
		}
		if test.change == "clear" {
			f.attempt.Reservation.Clear = f.clear(true)
		}
		m, base := f.manifest(t, ctx, hpWriter, true)
		id := "00000000-0000-4000-8000-000000000001"
		if test.change == "duplicate-id" {
			var reg storage.LifetimesRecord
			if err := decodeRecord(ctx, f.latest, &reg); err != nil {
				t.Fatal(err)
			}
			id = reg.Registrations[0].Id
		}
		if test.change == "retired-id" {
			older := newHPFixture(t, ctx, hpConfig{kind: cfg.kind, mode: cfg.mode})
			rm, b := older.manifest(t, ctx, hpStandalone, true)
			row := hpReader(rm, b, nil)
			row.Id = id
			f.root.Cursors = []*dispatch.CursorLease{older.cursor(t, ctx, row, 0)}
			f.addRoots(rm)
		}
		if test.change == "other-intent" || test.change == "pending-other" || test.change == "distinct-intent" {
			other := newHPFixture(t, ctx, hpConfig{kind: model.KindExecute, mode: storage.ExecutionMode_EXECUTION_MODE_READ_ONLY, key: "another-read"})
			other.attempt.Reservation, other.attempt.Terminal = nil, nil
			rm, base := other.manifest(t, ctx, hpRead, true)
			otherID := id
			if test.change == "distinct-intent" {
				otherID = hpID()
			}
			other.intent(t, ctx, rm, base, otherID, hpID(), test.change != "pending-other")
			f.add(other)
			f.cells[other.tx] = other.slot
			f.addRoots(rm)
		}
		holder := f.holder
		if test.change == "issuer" {
			holder = hpID()
		}
		v := f.intent(t, ctx, m, base, id, holder, test.change != "pending")
		g := hpReader(m, base, v)
		g.Kind = storage.RegistrationKind_REGISTRATION_KIND_WRITER
		if test.change == "no-intent" || test.change == "pending-manifest" {
			m.Intent = nil
		}
		m.Observed = test.change != "pending-manifest"
		if test.change != "absent" {
			f.addRoots(m)
		}
		if test.change == "bound" {
			r := f.attempt.Reservation
			for _, data := range []*[]byte{&r.PriorBody, &r.Body} {
				var reg storage.LifetimesRecord
				if err := decodeRecord(ctx, *data, &reg); err != nil {
					t.Fatal(err)
				}
				row := reg.Registrations[0]
				row.Kind = storage.RegistrationKind_REGISTRATION_KIND_RESULT
				row.Attempt = &storage.RegistrationAttempt{TransactionId: string(f.tx), AttemptId: 1}
				*data = hpEncode(t, ctx, &reg)
			}
			r.Sha256, f.latest = hpSum(r.Body), r.Body
		}
		prior := f.latest
		if test.change == "stale" || test.change == "pending-old" {
			prior = f.attempt.Reservation.Body
		}
		if test.change == "pending-old" || test.change == "pending-new" {
			f.attempt.Reservation.Renewals[0].Observed = false
		}
		var next storage.LifetimesRecord
		if err := decodeRecord(ctx, prior, &next); err != nil {
			t.Fatal(err)
		}
		switch test.change {
		case "remove":
			next.Registrations = nil
		case "edit":
			next.Registrations[0].RootManifest.Sha256 = strings.Repeat("3", 64)
		case "reader":
			g.Kind = storage.RegistrationKind_REGISTRATION_KIND_READER
		case "id":
			g.Id = hpID()
		case "holder":
			g.Incarnation = hpID()
		case "intent":
			g.Attempt.Intent.Sha256 = strings.Repeat("a", 64)
		case "roots":
			g.RootManifest.Location += "x"
		}
		next.Revision++
		next.Registrations = append(next.Registrations, g)
		slices.SortFunc(next.Registrations, func(a, b *storage.Registration) int {
			if c := strings.Compare(a.Id, b.Id); c != 0 {
				return c
			}
			return strings.Compare(a.Incarnation, b.Incarnation)
		})
		body := hpEncode(t, ctx, &next)
		s, p := newHEPool(t, ctx, f)
		root, _, _, err := p.load(ctx)
		if test.change == "issuer" {
			if kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent) {
				t.Fatalf("%s: wrong issuer should be refused by the prerequisite root load: %v", test.name, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: invalid fixture: %v", test.name, err)
		}
		before, reads := proto.CloneOf(root), s.reads
		err = p.checkWriterInsertion(ctx, root, f.tx, body)
		if (err != nil) != test.wantErr || !proto.Equal(before, root) || reads != s.reads || s.rootPuts != 0 || s.targetPuts != 0 {
			t.Errorf("%s: proposed insertion changed provider evidence, performed I/O or returned wrong result: %v", test.name, err)
		}
		if test.wantErr {
			kind := errors.TypeUnsupportedOperation
			switch test.change {
			case "absent", "pending-old", "pending-new", "no-intent", "pending", "pending-manifest":
				kind = errors.TypeTemporaryUnavailable
			case "edit", "stale":
				kind = errors.TypeInvalidArgument
			}
			if kindOf(err) != kind || (kind == errors.TypeUnsupportedOperation && !errors.Is(err, errors.ErrPermanent)) {
				t.Errorf("%s: wrong admission refusal classification: %v", test.name, err)
			}
		}
	}
}
