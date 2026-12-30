package catalog

import (
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestManifestIdentityRecovery supplies self-consistent manifest and intent bytes whose original identity lives
// in the separately persisted settled cell. Cold recovery must not accept history that the identity could not issue,
// even before an otherwise matching target could confirm a pending intent.
func TestManifestIdentityRecovery(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change string
		wantErr      bool
	}{
		{"Success: settled read identity and observed work agree", "", false},
		{"Success: ticketed DrainMember identity and observed writer work agree", "writer", false},
		{"Error: a ticketed publication of another kind cannot own control writer work", "other-writer", true},
		{"Success: pending intent agrees with original identity and target", "pending", false},
		{"Error: publication identity claimed by a ticketless read manifest", "mode", true},
		{"Error: ticketless manifest claims publication identity before any intent exists", "no-intent", true},
		{"Error: pending intent at exact target names another request digest", "pending-request", true},
		{"Error: observed intent names another identity digest", "digest", true},
		{"Error: observed intent names another request digest", "request", true},
		{"Error: observed intent exceeds its admitted deadline", "deadline", true},
		{"Error: stored intent omits its deadline", "missing-deadline", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindExecute, mode: storage.ExecutionMode_EXECUTION_MODE_READ_ONLY}
		writer := test.change == "writer" || test.change == "other-writer"
		if writer || test.change == "mode" || test.change == "no-intent" {
			cfg = hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
		}
		if test.change == "other-writer" {
			cfg.kind = model.KindExecute
		}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION})
		f.attempt.Terminal, f.status = nil, f.admitting
		shape := hpWriter
		if !writer {
			f.attempt.Reservation, f.mode, shape = nil, storage.ExecutionMode_EXECUTION_MODE_READ_ONLY, hpRead
		}
		m, base := f.manifest(t, ctx, shape, true)
		v := f.intent(t, ctx, m, base, hpID(), f.holder, true)
		switch test.change {
		case "digest":
			v.Identity.Sha256 = strings.Repeat("a", 64)
		case "request", "pending-request":
			v.RequestDigest = strings.Repeat("b", 64)
		case "deadline":
			var id storage.IdentityRecord
			if err := decodeRecord(ctx, f.slot.Create.Body, &id); err != nil {
				t.Fatal(err)
			}
			v.AbsoluteDeadline = storedTime(id.AdmittedDeadline.AsTime().Add(time.Second))
		}
		if test.change == "missing-deadline" {
			v.AbsoluteDeadline = nil
			var err error
			if m.Intent.Body, err = proto.Marshal(v); err != nil {
				t.Fatal(err)
			}
		} else {
			m.Intent.Body = hpEncode(t, ctx, v)
		}
		m.Intent.Sha256 = hpSum(m.Intent.Body)
		pending := test.change == "pending" || test.change == "pending-request"
		m.Intent.Observed = !pending
		if test.change == "no-intent" {
			m.Intent = nil
		}
		f.addRoots(m)
		s, p := newHEPool(t, ctx, f)
		root, _, _, err := p.load(ctx)
		if test.change == "missing-deadline" {
			if kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent) {
				t.Fatalf("%s: malformed intent passed the root decoder: %v", test.name, err)
			}
		} else {
			if err != nil {
				t.Fatalf("%s: fixture failed before identity preflight: %v", test.name, err)
			}
			i, ok := allocationIndex(root, f.tx)
			if !ok {
				t.Fatal("fixture is missing its allocation")
			}
			slot, _, err := p.slot(f.tx).load(ctx)
			if err != nil {
				t.Fatal(err)
			}
			if err := checkAllocation(ctx, root.Allocations[i], slot); err != nil {
				t.Fatalf("%s: fixture is not a settled matching allocation: %v", test.name, err)
			}
		}
		target := newLayout(hpScope).location(intentName(f.tx, 1))
		if pending {
			s.set(target, m.Intent.Body)
		}
		intentReads := 0
		s.onGet = func(_ *hpStore, location string) {
			if location == target {
				intentReads++
			}
		}
		d := &identityDomain{pool: p}
		err = d.recover(ctx)
		want := 0
		if pending && !test.wantErr {
			want = 1
		}
		if (err != nil) != test.wantErr || test.wantErr && (kindOf(err) != errors.TypeCorruptMetadata || !errors.Is(err, errors.ErrPermanent)) ||
			d.ready == test.wantErr || s.rootPuts != want || intentReads != want || s.targetPuts != 0 {
			t.Errorf("%s: ready %t, provider writes %d, intent reads %d, target writes %d: %v", test.name, d.ready, s.rootPuts, intentReads, s.targetPuts, err)
		}
	}
}
