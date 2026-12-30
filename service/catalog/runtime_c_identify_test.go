package catalog_test

// TEST-ONLY actual regression of Identify's Existing provenance, over the rcEnv of runtime_c_env_test.go and the
// TEST-ONLY dispatcher of controlfake_test.go. It drives the native Identify; it is not C acceptance.

import (
	"bytes"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestRCIdentifyExisting calls Identify for one frozen command, requested deadline and admitted deadline, once or
// twice, and requires Existing to report only what the call proved. An identity is new only when one of the call's own
// conditional creates was answered as applied. A call that finds the identity by reading it back, whether another call
// wrote it with the same bytes in the same server second or its own create's answer was lost or rejected, cannot prove
// it new and must attach to the stored identity with Existing set. No call may overwrite either record or begin an
// attempt.
func TestRCIdentifyExisting(t *testing.T) {
	t.Parallel()

	const (
		identity = "identity.pb"
		status   = "status.pb"
	)
	// How a row's second Identify runs; none makes one call.
	const (
		none = iota
		same
		other
		concurrent
	)
	tests := []struct {
		name string
		// faulted shapes the answer to the first identity create with reply.
		faulted bool
		reply   fakeReply
		repeat  int
		// advance moves the manual clock before a sequential repeat; sameSecond requires it to stay within the first
		// call's server second, so both calls encode byte-identical identity records.
		advance    time.Duration
		sameSecond bool
		// want is each call's Existing; a concurrent row's first call is the one whose create the backend applies.
		want []bool
		// sends is the number of identity creates sent.
		sends int
	}{
		{name: "Success: a fresh identity create answered as applied is new", repeat: none, want: []bool{false}, sends: 1},
		{
			name:   "Success: a byte-identical repeat in the same process at the same instant returns the existing identity",
			repeat: same, want: []bool{false, true}, sends: 2,
		},
		{
			name:   "Success: a byte-identical repeat later in the same server second returns the existing identity",
			repeat: same, advance: 400 * time.Millisecond, sameSecond: true, want: []bool{false, true}, sends: 2,
		},
		{
			name:   "Success: a byte-identical repeat through another process at the same instant returns the existing identity",
			repeat: other, want: []bool{false, true}, sends: 2,
		},
		{
			name:   "Success: a repeat in a later server second returns the existing identity",
			repeat: same, advance: 2 * time.Second, want: []bool{false, true}, sends: 2,
		},
		{
			name:    "Success: an identity create applied with its answer lost attaches to the stored identity",
			faulted: true, reply: fakeLost, want: []bool{true}, sends: 1,
		},
		{
			name:    "Success: an identity create applied but answered 412 attaches to the stored identity",
			faulted: true, reply: fakeRejected, want: []bool{true}, sends: 1,
		},
		{
			name:    "Success: an identity create lost unapplied is resent and the resend answered as applied is new",
			faulted: true, reply: fakeDropped, want: []bool{false}, sends: 2,
		},
		{
			name:   "Success: of two concurrent byte-identical identity creates only the one answered as applied is new",
			repeat: concurrent, want: []bool{false, true}, sends: 2,
		},
	}

	for _, test := range tests {
		ctx := t.Context()
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(principal, cmd.Kind())
		admitted := now.Add(5 * time.Minute)
		call := func() catalog.IdentityArgs {
			return catalog.IdentityArgs{Command: cmd, Credential: e.access.credential(principal), Deadline: admitted}
		}
		if test.sameSecond && !now.Add(test.advance).Truncate(time.Second).Equal(now.Truncate(time.Second)) {
			t.Fatalf("TestRCIdentifyExisting(%s): the manual clock %s leaves its second after %s", test.name, now, test.advance)
		}
		// The env holds one transaction, so any identity create is its.
		prefix := e.fb.name("transactions") + "/"
		identityPut := func(client string) func(fakeRequest) bool {
			return func(r fakeRequest) bool {
				return r.Op == fakePut && strings.HasPrefix(r.Name, prefix) && strings.HasSuffix(r.Name, "/"+identity) &&
					(client == "" || r.Client == client)
			}
		}
		if test.faulted {
			e.fb.arm(fakeFault{Match: identityPut(""), Reply: test.reply})
		}

		var (
			ids   []catalog.Identity
			errs  []error
			first map[string]fakeObjectState
		)
		rel := func(tx model.TransactionID, name string) string { return "transactions/" + string(tx) + "/" + name }
		switch test.repeat {
		case concurrent:
			procs := []rcProcess{p, e.open()}
			ids, errs = make([]catalog.Identity, len(procs)), make([]error, len(procs))
			held := make([]*fakeArmed, len(procs))
			calls := make([]*chCall, len(procs))
			for i, proc := range procs {
				args := call()
				held[i] = e.fb.arm(fakeFault{Match: identityPut(proc.client), Hold: true})
				calls[i] = chGo(ctx, func() error {
					ids[i], errs[i] = proc.s.Identify(ctx, args)
					return nil
				})
				held[i].InFlight()
			}
			if ev := held[0].Apply(); ev.Status != http.StatusCreated {
				t.Errorf("TestRCIdentifyExisting(%s): the first applied create got status %d, want 201", test.name, ev.Status)
			}
			if ev := held[1].Apply(); ev.Status != http.StatusConflict {
				t.Errorf("TestRCIdentifyExisting(%s): the second applied create got status %d, want 409", test.name, ev.Status)
			}
			// The rejected create's caller is answered and finishes Identify while the applied one's still waits.
			held[1].Respond(fakeAnswered)
			calls[1].wait(t)
			held[0].Respond(fakeAnswered)
			for _, c := range calls {
				c.wait(t)
			}
		default:
			procs := []rcProcess{p}
			switch test.repeat {
			case same:
				procs = append(procs, p)
			case other:
				procs = append(procs, e.open())
			}
			for i, proc := range procs {
				if i > 0 {
					e.fb.clock.Advance(test.advance)
				}
				id, err := proc.s.Identify(ctx, call())
				ids, errs = append(ids, id), append(errs, err)
				if i == 0 && err == nil {
					first = map[string]fakeObjectState{}
					for _, name := range []string{identity, status} {
						first[name], _ = e.fb.object(rel(id.Transaction, name))
					}
				}
			}
		}

		failed := false
		for i, err := range errs {
			if err != nil {
				t.Errorf("TestRCIdentifyExisting(%s): call %d: got err == %v, want err == nil", test.name, i, err)
				failed = true
			}
		}
		if failed {
			continue
		}
		existing := make([]bool, len(ids))
		for i, id := range ids {
			existing[i] = id.Existing
		}
		if !slices.Equal(existing, test.want) {
			t.Errorf("TestRCIdentifyExisting(%s): got Existing %v, want %v", test.name, existing, test.want)
		}

		tx := ids[0].Transaction
		idObj, iok := e.fb.object(rel(tx, identity))
		stObj, sok := e.fb.object(rel(tx, status))
		if !iok || !sok {
			t.Errorf("TestRCIdentifyExisting(%s): identity stored %t and status stored %t, want both", test.name, iok, sok)
			continue
		}
		var gotIdentity storage.IdentityRecord
		var gotStatus storage.StatusRecord
		if err := proto.Unmarshal(idObj.Data, &gotIdentity); err != nil {
			t.Errorf("TestRCIdentifyExisting(%s): identity record: %v", test.name, err)
			continue
		}
		if err := proto.Unmarshal(stObj.Data, &gotStatus); err != nil {
			t.Errorf("TestRCIdentifyExisting(%s): status record: %v", test.name, err)
			continue
		}
		storedAdmitted, storedRequested := gotIdentity.GetAdmittedDeadline().AsTime(), gotIdentity.GetRequestedDeadline().AsTime()
		if !storedAdmitted.Equal(admitted) || !storedRequested.Equal(cmd.Deadline()) {
			t.Errorf("TestRCIdentifyExisting(%s): the stored identity admits %s of requested %s, want %s of %s",
				test.name, storedAdmitted, storedRequested, admitted, cmd.Deadline())
		}
		wantRecord := model.ObjectRef{Location: e.fb.location(rel(tx, identity)), Digest: idObj.Digest, Size: int64(len(idObj.Data))}
		for i, id := range ids {
			switch {
			case id.Transaction != tx || id.Digest != ids[0].Digest || id.Record != wantRecord:
				t.Errorf("TestRCIdentifyExisting(%s): call %d: got transaction %s digest %x record %+v, want %s %x %+v",
					test.name, i, id.Transaction, id.Digest, id.Record, tx, ids[0].Digest, wantRecord)
			case !id.Deadline.Equal(admitted):
				t.Errorf("TestRCIdentifyExisting(%s): call %d: got admitted deadline %s, want the stored %s", test.name, i, id.Deadline, admitted)
			case id.Attempt != 0 || id.Kind != cmd.Kind() || id.Mode != cmd.Mode():
				t.Errorf("TestRCIdentifyExisting(%s): call %d: got attempt %d kind %s mode %v, want no attempt of %s %v",
					test.name, i, id.Attempt, id.Kind, id.Mode, cmd.Kind(), cmd.Mode())
			}
		}
		wantStatus := &storage.StatusRecord{
			FormatVersion: 1, TransactionId: string(tx), RequestDigest: gotIdentity.GetRequestDigest(), ExecutionMode: gotIdentity.GetExecutionMode(),
		}
		if !proto.Equal(&gotStatus, wantStatus) {
			t.Errorf("TestRCIdentifyExisting(%s): got status %v, want the initial status %v", test.name, &gotStatus, wantStatus)
		}

		for _, name := range []string{identity, status} {
			created, replacing := 0, 0
			for _, ev := range e.fb.journal(fakeApplied, e.fb.on(fakePut, rel(tx, name))) {
				if ev.Status/100 == 2 {
					created++
				}
			}
			for _, ev := range e.fb.journal(fakeSent, e.fb.on(fakePut, rel(tx, name))) {
				if ev.Request.IfMatch != "" || !ev.Request.IfNoneMatch {
					replacing++
				}
			}
			if created != 1 || replacing != 0 {
				t.Errorf("TestRCIdentifyExisting(%s): the backend applied %d writes of %s and was sent %d unconditional or replacing writes, want one create and none",
					test.name, created, name, replacing)
			}
			if obj, ok := first[name]; ok {
				if cur, _ := e.fb.object(rel(tx, name)); cur.ETag != obj.ETag || !bytes.Equal(cur.Data, obj.Data) {
					t.Errorf("TestRCIdentifyExisting(%s): %s changed after the first call", test.name, name)
				}
			}
		}
		if got := len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel(tx, identity)))); got != test.sends {
			t.Errorf("TestRCIdentifyExisting(%s): got %d identity creates sent, want %d", test.name, got, test.sends)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestRCIdentifyExisting(%s): %s", test.name, msg)
		}
		for _, line := range rcBodies(e) {
			t.Errorf("TestRCIdentifyExisting(%s): %s", test.name, line)
		}
	}
}
