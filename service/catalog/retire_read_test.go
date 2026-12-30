package catalog_test

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestRetireUnstartedRead runs the explicit expiry fence against the funded control dispatcher. A late or
// uncertain send is not replayable evidence; only an observed terminal status establishes a failed admission.
func TestRetireUnstartedRead(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, fault string
		wantErr     bool
	}{
		{"Success: original owner retires an expired empty status", "", false},
		{"Error: live admission deadline", "live", true},
		{"Error: foreign caller", "caller", true},
		{"Error: previously admitted attempt", "active", true},
		{"Error: first allocation reply dropped", "dropped", true},
		{"Error: terminal request dropped after confirmed allocation", "terminal", true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		h := handoffProvider(t, e, 16)
		call := ptDurable(t, e, rcProcess{s: h.s})
		if test.fault == "active" {
			if _, err := h.s.Pin(ctx, call); err != nil {
				t.Fatal(err)
			}
		}
		if test.fault != "live" {
			e.fb.clock.Advance(call.Identity.Deadline.Sub(e.fb.clock.Now()) + time.Second)
		}
		tx := call.Identity.Transaction
		on := e.fb.on(fakePut, chTxRel(tx, "status.pb"))
		mark := len(e.fb.events())
		cred := call.Credential
		if test.fault == "caller" {
			cred = e.access.credential(newTestPrincipal())
		} else if test.fault == "dropped" {
			e.fb.arm(fakeFault{Match: on, Reply: fakeDropped})
		} else if test.fault == "terminal" {
			e.fb.arm(fakeFault{Match: on, Reply: fakeAnswered})
			e.fb.arm(fakeFault{Match: on, Reply: fakeDropped})
		}
		err := h.s.RetireUnstartedRead(ctx, call.Command, cred)
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: retirement: %v", test.name, err)
		}
		sends := len(cwWrites(e.fb.events()[mark:], on))
		switch test.fault {
		case "caller", "live", "active":
			if sends != 0 {
				t.Fatalf("%s: dispatched status replacement", test.name)
			}
		case "dropped", "terminal":
			got, cause := h.s.ReadOutcome(ctx, cred, call.Command.Key())
			want := model.AttemptID(0)
			if test.fault == "terminal" {
				want = 1
			}
			if sends != int(want)+1 || cause != nil || got.State.Type() != model.ExecutionResultTypePending || got.Attempt != want {
				t.Fatalf("%s: missing allocation was retried or misclassified: %v", test.name, cause)
			}
			before := len(e.fb.events())
			if err := h.s.RetireUnstartedRead(ctx, call.Command, cred); err == nil || len(cwWrites(e.fb.events()[before:], on)) != 0 {
				t.Fatalf("%s: another maintenance call replayed a status write: %v", test.name, err)
			}
		default:
			if err := h.recoverPool(); err != nil {
				t.Fatalf("%s: funded terminal observation: %v", test.name, err)
			}
			got, cause := h.s.ReadOutcome(ctx, cred, call.Command.Key())
			if sends != 2 || fakeTypeOf(cause) != errors.TypeDeadlineExceeded || got.Results.Len() != 0 {
				t.Fatalf("%s: sends %d, outcome %v", test.name, sends, cause)
			}
			before := len(e.fb.events())
			if err := h.s.RetireUnstartedRead(ctx, call.Command, cred); fakeTypeOf(err) != errors.TypeAlreadyExists ||
				len(cwWrites(e.fb.events()[before:], on)) != 0 {
				t.Fatalf("%s: retired identity was changed again: %v", test.name, err)
			}
		}
	}
}
