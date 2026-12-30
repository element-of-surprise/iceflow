package catalog_test

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// TestReadStatusStore verifies that only exact status readback can finish an ambiguous first read
// admission or failure. A dropped transition keeps its registration and completion funding across recovery.
func TestReadStatusStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		terminal bool
		reply    fakeReply
		wantErr  bool
	}{
		{"Success: lost NEW status reply grants a pin after readback", false, fakeLost, false},
		{"Error: dropped NEW status grants no pin", false, fakeDropped, true},
		{"Success: lost READ_FAILED reply permits evidenced release", true, fakeLost, false},
		{"Error: dropped READ_FAILED reply leaves registration live", true, fakeDropped, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance := cursorProvider(t, e, 6)
		call := ptDurable(t, e, rcProcess{s: s})
		status := chTxRel(call.Identity.Transaction, "status.pb")
		initial, _ := e.fb.object(status)
		match := func(r fakeRequest) bool {
			return e.fb.on(fakePut, status)(r) && r.IfMatch != "" && r.IfMatch != initial.ETag
		}
		if !test.terminal {
			e.fb.arm(fakeFault{Match: match, Reply: test.reply})
		}
		pin, err := s.Pin(ctx, call)
		if fail := !test.terminal && test.wantErr; (err != nil) != fail || pin.Registration.ID.IsZero() != fail {
			t.Fatalf("%s: Pin %s, %v", test.name, pin.Registration.ID, err)
		}
		if test.terminal {
			e.fb.arm(fakeFault{Match: match, Reply: test.reply})
		}
		if test.terminal || !test.wantErr {
			if err := s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration, Cause: errors.ErrInvalidArgument(ctx, errors.New("read stopped"))}); (err != nil) != test.wantErr {
				t.Fatalf("%s: Release: %v", test.name, err)
			}
		}
		if err := recoverPool(); (err != nil) != test.wantErr {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		actual, _ := e.fb.object(status)
		var st storage.StatusRecord
		if err := proto.Unmarshal(actual.Data, &st); err != nil || len(st.Attempts) != 1 {
			t.Fatalf("%s: status %v, %v", test.name, &st, err)
		}
		wantPuts := 2
		if !test.terminal && test.wantErr {
			wantPuts = 1
		}
		if len(e.fb.journal(fakeSent, match)) != wantPuts {
			t.Fatalf("%s: an unresolved status was replayed", test.name)
		}
		regs := ggRegistry(t, e).Registrations
		b := balance()
		if test.wantErr {
			if len(regs) != 1 || b[2] == 0 || st.Attempts[0].Phase == storage.AttemptPhase_ATTEMPT_PHASE_TERMINAL {
				t.Fatalf("%s: unresolved status lost its reader or funding: %v, %v", test.name, &st, b)
			}
		} else if len(regs) != 0 || b[1] != 0 || b[2] != 0 || st.Attempts[0].Outcome != storage.AttemptOutcome_ATTEMPT_OUTCOME_READ_FAILED {
			t.Fatalf("%s: terminal read not settled: %v, %v", test.name, &st, b)
		}
	}
}
