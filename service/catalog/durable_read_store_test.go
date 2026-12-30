package catalog_test

import (
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// TestDurableReadStore drives first durable read admission, renewal and failure release. An absent
// manifest or intent keeps its byte charge; neither admission nor pool recovery may send a registry write for it.
func TestDurableReadStore(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		reply       fakeReply
		missing     bool
		intentFault bool
	}{
		{"Success: first read manifest observed after lost acknowledgement", fakeLost, false, false},
		{"Error: unconfirmed manifest remains pending after restart", fakeDropped, true, false},
		{"Success: read intent observed after lost acknowledgement", fakeLost, false, true},
		{"Error: unconfirmed intent remains pending after restart", fakeDropped, true, true},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		s, recoverPool, balance := cursorProvider(t, e, 8)
		call := ptDurable(t, e, rcProcess{s: s})
		manifest := func(r fakeRequest) bool {
			return r.Client == "borrow" && r.Op == fakePut && strings.Contains(r.Name, "/control/roots/")
		}
		intent := func(r fakeRequest) bool {
			return r.Client == "borrow" && r.Op == fakePut && strings.HasSuffix(r.Name, "/intent.pb")
		}
		fault := manifest
		if test.intentFault {
			fault = intent
		}
		e.fb.arm(fakeFault{Match: fault, Reply: test.reply})
		pin, err := s.Pin(t.Context(), call)
		if (err != nil) != test.missing || pin.Registration.ID.IsZero() != test.missing {
			t.Fatalf("%s: Pin %s, %v", test.name, pin.Registration.ID, err)
		}
		puts := e.fb.journal(fakeSent, manifest)
		if len(puts) != 1 || !puts[0].Request.IfNoneMatch {
			t.Fatalf("%s: expected one manifest create, got %v (Pin %v)", test.name, puts, err)
		}
		obj, exists := e.fb.object(strings.TrimPrefix(puts[0].Request.Name, e.fb.base))
		if exists == (test.missing && !test.intentFault) {
			t.Fatalf("%s: manifest exists: %v", test.name, exists)
		}
		intents := e.fb.journal(fakeSent, intent)
		if exists {
			if len(intents) != 1 || !intents[0].Request.IfNoneMatch {
				t.Fatalf("%s: unexpected intent sends: %v (Pin %v)", test.name, intents, err)
			}
			obj, ok := e.fb.object(strings.TrimPrefix(intents[0].Request.Name, e.fb.base))
			if ok == test.missing {
				t.Fatalf("%s: intent exists: %v", test.name, ok)
			}
			if ok {
				var v storage.IntentRecord
				if err := proto.Unmarshal(obj.Data, &v); err != nil || v.TransactionId != string(call.Identity.Transaction) || v.AttemptId != 1 ||
					v.ExecutionMode != storage.ExecutionMode_EXECUTION_MODE_READ_ONLY || v.RegistrationId == "" {
					t.Fatalf("%s: read intent %v, %v", test.name, &v, err)
				}
			}
		} else if len(intents) != 0 {
			t.Fatalf("%s: sent intent without its manifest", test.name)
		}
		if exists {
			var rec storage.RootsRecord
			if err := proto.Unmarshal(obj.Data, &rec); err != nil {
				t.Fatal(err)
			}
			if len(rec.Snapshots) == 0 || len(rec.OutputPrefixes) != 1 || !strings.Contains(rec.OutputPrefixes[0], string(call.Identity.Transaction)) {
				t.Fatalf("%s: wrong first read roots: %v", test.name, &rec)
			}
		}
		if err := recoverPool(); (err != nil) != test.missing {
			t.Fatalf("%s: recovery: %v", test.name, err)
		}
		b := balance()
		var pending int64
		if test.missing {
			pending = e.fb.journal(fakeSent, fault)[0].Request.Size
		}
		if b[1] != pending {
			t.Fatalf("%s: recovered balance: %v", test.name, b)
		}
		if !test.missing {
			regs := ggRegistry(t, e).Registrations
			if len(regs) != 1 || regs[0].Id != pin.Registration.ID.String() {
				t.Fatalf("%s: registration not installed", test.name)
			}
			e.fb.clock.Advance(5 * time.Second)
			fresh, err := s.Renew(t.Context(), pin.Registration)
			if err != nil || !fresh.ExpiresAt.After(pin.Registration.ExpiresAt) {
				t.Fatalf("%s: durable reader renewal: %v, %v", test.name, fresh.ExpiresAt, err)
			}
			cause := errors.ErrInvalidArgument(t.Context(), errors.New("fixture stopped read"))
			if err := s.Release(t.Context(), catalog.ReleaseArgs{Registration: pin.Registration, Cause: cause}); err != nil {
				t.Fatalf("%s: Release: %v", test.name, err)
			}
			if err := recoverPool(); err != nil {
				t.Fatalf("%s: recovery after Release: %v", test.name, err)
			}
			final := balance()
			if final[1] != 0 || final[2] != 0 || final[3] != 0 || final[0]+final[4] != e.capacity {
				t.Fatalf("%s: unfinished read release: %v", test.name, final)
			}
		}
		if len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatal("manifest creation installed a registration")
		}
		registryWrites := e.fb.journal(fakeSent, func(r fakeRequest) bool { return r.Client == "borrow" && e.fb.on(fakePut, crRegistry)(r) })
		wantWrites := 0
		if !test.missing {
			wantWrites = 3 // registration, renewal and removal
		}
		if len(registryWrites) != wantWrites {
			t.Fatalf("%s: registry writes sent: got %d, want %d", test.name, len(registryWrites), wantWrites)
		}
	}
}
