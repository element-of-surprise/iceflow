package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/proto"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// ruWriter admits, through the catalog's own Identify, Reserve and Pin, a DrainMember writer over the published
// chain of a ggEnv whose plan writes sales.orders, so its intent's output prefixes are its control directory and
// that table's attempt directory. Nothing is seeded after admission.
func ruWriter(t *testing.T) *pcTx {
	t.Helper()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	x := &pcTx{t: t, e: e.rcEnv, p: p, principal: newTestPrincipal()}
	now := e.fb.clock.Now()
	x.cmd = rcDrain(t, x.principal, "node-a", now.Add(9*time.Minute))
	e.access.policy.allow(x.principal, "read", x.cmd.Kind())
	x.identify(now)
	ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
		Identity: x.id, Command: x.cmd, Credential: e.access.credential(x.principal), Deadline: now.Add(4 * time.Minute),
	})
	if err != nil {
		t.Fatalf("ruWriter: Reserve: %v", err)
	}
	x.ticket = ticket
	orders := e.tables.OrdersV2.TableID
	x.plan = catalog.ExecutionPlan{
		Sets: model.EffectiveSets{
			Writes:      immutable.NewSlice([]model.TableID{orders}),
			Definitions: immutable.NewMap(map[model.TableID]model.Digest{orders: sha256.Sum256([]byte("ru definition"))}),
		},
		Bindings: immutable.NewMap(map[model.TableName]model.TableID{model.NewTableName("sales", "orders"): orders}),
	}
	x.pin(catalog.PinArgs{Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Reservation: &x.ticket})
	return x
}

// ruTableDir is the layout-relative output directory of table under attempt n of x's transaction.
func ruTableDir(x *pcTx, table string, n model.AttemptID) string {
	return "tables/sales/" + table + "/attempts/" + string(x.id.Transaction) + "/" + strconv.FormatUint(uint64(n), 10) + "/"
}

// ruObject is an object of role at the layout-relative rel holding body.
func ruObject(x *pcTx, rel, body string, role catalog.ObjectRole) catalog.ClosureObject {
	return catalog.ClosureObject{
		Ref:  model.ObjectRef{Location: genesisLocation(x.e.genesis.Scope, rel), Digest: sha256.Sum256([]byte(body)), Size: int64(len(body))},
		Role: role,
	}
}

// ruIntent is the layout-relative name of x's upload intent for location.
func ruIntent(x *pcTx, location string) string {
	sum := sha256.Sum256([]byte(location))
	return x.dir() + "uploads/" + hex.EncodeToString(sum[:]) + ".pb"
}

// ruRecord records obj for x before the call under test.
func ruRecord(x *pcTx, obj catalog.ClosureObject) {
	x.t.Helper()
	if err := x.p.s.RecordUpload(x.t.Context(), catalog.UploadArgs{Registration: x.pinned.Registration, Object: obj}); err != nil {
		x.t.Fatalf("ruRecord: RecordUpload: %v", err)
	}
}

// TestRecordUploadOnce checks the registry observation and single-send boundary of an upload declaration.
// Neither a private deadline extension nor an ambiguous absence permits a second create or a registry write.
func TestRecordUploadOnce(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, setup string
		reply       fakeReply
		wantErr     bool
		kind        errors.Type
		sends       int
	}{
		{name: "Success: stored expiry outlives cached stop", setup: "local", reply: fakeAnswered, sends: 1},
		{name: "Success: exact readback after lost reply", reply: fakeLost, sends: 1},
		{name: "Error: no resend after absent readback", reply: fakeDropped, wantErr: true, kind: errors.TypeIndeterminateCommit, sends: 1},
		{name: "Error: stored expiry precedes forged stop", setup: "expired", wantErr: true, kind: errors.TypePreconditionFailed},
		{name: "Error: substituted protected root", setup: "root", wantErr: true, kind: errors.TypeInvalidArgument},
	}
	for _, test := range tests {
		x := ruWriter(t)
		reg := x.pinned.Registration
		switch test.setup {
		case "local":
			reg.ExpiresAt = time.Time{}
		case "expired":
			x.e.fb.clock.Advance(10 * time.Minute)
			reg.ExpiresAt = x.e.fb.clock.Now().Add(time.Hour)
		case "root":
			reg.RootManifest.Digest[0] ^= 1
		}
		o := ruObject(x, ruTableDir(x, "orders", x.n())+"data/part-0.parquet", "one declaration", catalog.RoleData)
		rel := ruIntent(x, o.Ref.Location)
		on := x.e.fb.on(fakePut, rel)
		if test.reply == fakeLost || test.reply == fakeDropped {
			x.e.fb.arm(fakeFault{Match: on, Reply: test.reply})
		}
		mark := len(x.e.fb.events())
		err := x.p.s.RecordUploadOnce(t.Context(), catalog.UploadArgs{Registration: reg, Object: o})
		if (err != nil) != test.wantErr || test.wantErr && fakeTypeOf(err) != test.kind {
			t.Fatalf("%s: wrong declaration outcome: %v", test.name, err)
		}
		ops := ocSince(x.e, mark)
		if ops.count(fakePut, on) != test.sends || ops.count(fakePut, nil) != test.sends || ops.count(fakeDelete, nil) != 0 ||
			ops.count(fakeAcquire, nil) != 0 || ops.count(fakeGet, x.e.fb.on(fakeGet, crRegistry)) != 1 {
			t.Fatalf("%s: expected one registry GET and only %d declaration sends", test.name, test.sends)
		}
		if _, ok := x.e.fb.object(rel); ok == test.wantErr {
			t.Fatalf("%s: unexpected stored declaration: %t", test.name, ok)
		}
	}
}

// TestRecordUpload checks RecordUpload for a writer the catalog admitted. A recorded object's upload intent holds
// exactly the object and is the call's only write; the object itself is never uploaded. Recording the identical
// object again changes nothing, and another object at its location conflicts and keeps the first. An object outside
// the attempt's table output prefixes or the catalog's scope, a role a writer does not upload, a registration that
// expired and an attempt that no longer executes are each refused before any write.
func TestRecordUpload(t *testing.T) {
	t.Parallel()
	data := func(x *pcTx) catalog.ClosureObject {
		return ruObject(x, ruTableDir(x, "orders", x.n())+"data/part-0.parquet", "ru data", catalog.RoleData)
	}
	run := func(x *pcTx) catalog.ClosureObject {
		return ruObject(x, ruTableDir(x, "orders", x.n())+"indexes/pk/run-0.sst", "ru run", catalog.RoleIndexRun)
	}
	tests := []struct {
		name string
		// object is the object the call under test records; data when nil.
		object func(x *pcTx) catalog.ClosureObject
		// before runs before the call under test.
		before   func(x *pcTx, obj catalog.ClosureObject)
		wantErr  bool
		wantType errors.Type
		// puts is how many writes the call sends, every one to the upload intent's name.
		puts int
		// stored is the object whose intent the call must leave stored, or nil when no intent may be stored.
		stored func(x *pcTx) catalog.ClosureObject
	}{
		{
			name:   "Success: records the exact upload intent of a data object and uploads no object",
			puts:   1,
			stored: data,
		},
		{
			name:   "Success: records the exact upload intent of an index run",
			object: run,
			puts:   1,
			stored: run,
		},
		{
			name: "Error: uncollectible filename inside the admitted directory",
			object: func(x *pcTx) catalog.ClosureObject {
				return ruObject(x, ruTableDir(x, "orders", x.n())+"data/part.txt", "ru data", catalog.RoleData)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: managed filename of a different role inside the admitted directory",
			object: func(x *pcTx) catalog.ClosureObject {
				obj := run(x)
				obj.Role = catalog.RoleData
				return obj
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name:   "Success: recording the identical object again keeps its intent",
			before: func(x *pcTx, obj catalog.ClosureObject) { ruRecord(x, obj) },
			puts:   1,
			stored: data,
		},
		{
			name: "Error: another object at the same location conflicts and keeps the first",
			object: func(x *pcTx) catalog.ClosureObject {
				return ruObject(x, ruTableDir(x, "orders", x.n())+"data/part-0.parquet", "ru other data", catalog.RoleData)
			},
			before:  func(x *pcTx, _ catalog.ClosureObject) { ruRecord(x, data(x)) },
			wantErr: true, wantType: errors.TypeAlreadyExists,
			puts:   1,
			stored: data,
		},
		{
			name: "Error: an object of a table the attempt does not write",
			object: func(x *pcTx) catalog.ClosureObject {
				return ruObject(x, ruTableDir(x, "items", x.n())+"data/part-0.parquet", "ru data", catalog.RoleData)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: an object of another attempt",
			object: func(x *pcTx) catalog.ClosureObject {
				return ruObject(x, ruTableDir(x, "orders", x.n()+1)+"data/part-0.parquet", "ru data", catalog.RoleData)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: an object in the attempt's control directory",
			object: func(x *pcTx) catalog.ClosureObject {
				return ruObject(x, x.dir()+"data/part-0.parquet", "ru data", catalog.RoleData)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: an object in another container",
			object: func(x *pcTx) catalog.ClosureObject {
				obj := data(x)
				obj.Ref.Location = canonicalLocation("elsewhere", ruTableDir(x, "orders", x.n())+"data/part-0.parquet")
				return obj
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: an object of the catalog's container outside its prefix",
			object: func(x *pcTx) catalog.ClosureObject {
				obj := data(x)
				obj.Ref.Location = canonicalLocation(x.e.genesis.Scope.Container, "elsewhere/"+ruTableDir(x, "orders", x.n())+"data/part-0.parquet")
				return obj
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: a role a writer does not upload",
			object: func(x *pcTx) catalog.ClosureObject {
				return ruObject(x, ruTableDir(x, "orders", x.n())+"data/part-0.parquet", "ru data", catalog.RoleUnknown)
			},
			wantErr: true, wantType: errors.TypeInvalidArgument,
		},
		{
			name: "Error: registration expired",
			before: func(x *pcTx, _ catalog.ClosureObject) {
				x.e.fb.clock.Advance(x.pinned.Registration.ExpiresAt.Sub(x.e.fb.clock.Now()) + time.Minute)
			},
			wantErr: true, wantType: errors.TypePreconditionFailed,
		},
		{
			name: "Error: attempt released and fenced before its registration expired",
			before: func(x *pcTx, _ catalog.ClosureObject) {
				err := x.p.s.Release(x.t.Context(), catalog.ReleaseArgs{Registration: x.pinned.Registration, Cause: rcoCause(x.t)})
				if err != nil {
					x.t.Fatalf("Release: %v", err)
				}
			},
			wantErr: true, wantType: errors.TypePreconditionFailed,
		},
	}

	for _, test := range tests {
		x := ruWriter(t)
		obj := data(x)
		if test.object != nil {
			obj = test.object(x)
		}
		if test.before != nil {
			test.before(x, obj)
		}
		rel := ruIntent(x, obj.Ref.Location)
		prior, had := x.e.fb.object(rel)
		phase := x.attempt().GetPhase()
		mark := len(x.e.fb.events())

		err := x.p.s.RecordUpload(t.Context(), catalog.UploadArgs{Registration: x.pinned.Registration, Object: obj})
		if msg := rcCheckErr(err, test.wantErr, test.wantType, rcPermanent); msg != "" {
			t.Errorf("TestRecordUpload(%s): %s", test.name, msg)
		}

		sent, name := ocSince(x.e, mark), x.e.fb.name(rel)
		if n := sent.count(fakePut, func(r fakeRequest) bool { return r.Name == name }); n != test.puts {
			t.Errorf("TestRecordUpload(%s): sent %d writes of the upload intent, want %d", test.name, n, test.puts)
		}
		if n := sent.count(fakePut, nil) + sent.count(fakeDelete, nil); n != test.puts {
			t.Errorf("TestRecordUpload(%s): sent %d writes and deletes, want only the upload intent's %d", test.name, n, test.puts)
		}
		if got := x.attempt().GetPhase(); got != phase {
			t.Errorf("TestRecordUpload(%s): attempt phase is %v, want it unchanged at %v", test.name, got, phase)
		}
		for _, b := range rcBodies(x.e) {
			t.Errorf("TestRecordUpload(%s): %s", test.name, b)
		}

		o, ok := x.e.fb.object(rel)
		if test.stored == nil {
			if ok {
				t.Errorf("TestRecordUpload(%s): an upload intent is stored at %s", test.name, rel)
			}
			continue
		}
		if !ok {
			t.Errorf("TestRecordUpload(%s): no upload intent is stored at %s", test.name, rel)
			continue
		}
		if had && (o.ETag != prior.ETag || !bytes.Equal(o.Data, prior.Data)) {
			t.Errorf("TestRecordUpload(%s): the earlier upload intent was replaced", test.name)
		}
		want := test.stored(x)
		got := &storage.UploadIntentRecord{}
		if err := proto.Unmarshal(o.Data, got); err != nil {
			t.Errorf("TestRecordUpload(%s): upload intent: %v", test.name, err)
			continue
		}
		role := map[catalog.ObjectRole]storage.ObjectRole{
			catalog.RoleData: storage.ObjectRole_OBJECT_ROLE_DATA, catalog.RoleIndexRun: storage.ObjectRole_OBJECT_ROLE_INDEX_RUN,
		}[want.Role]
		wantRecord := &storage.UploadIntentRecord{
			FormatVersion: 1, TransactionId: string(x.id.Transaction), AttemptId: uint64(x.n()),
			Object: &storage.Object{
				Location: want.Ref.Location, Sha256: hex.EncodeToString(want.Ref.Digest[:]), ByteLength: uint64(want.Ref.Size), Role: role,
			},
		}
		if !proto.Equal(got, wantRecord) {
			t.Errorf("TestRecordUpload(%s): upload intent is %v, want %v", test.name, got, wantRecord)
		}
		objRel, err := genesisRel(x.e.genesis.Scope, want.Ref.Location)
		if err != nil {
			t.Fatalf("TestRecordUpload(%s): %v", test.name, err)
		}
		if _, uploaded := x.e.fb.object(objRel); uploaded {
			t.Errorf("TestRecordUpload(%s): the object itself is stored", test.name)
		}
		if st := x.registration(); st != storage.RegistrationState_REGISTRATION_STATE_LIVE {
			t.Errorf("TestRecordUpload(%s): registration is %v, want it still LIVE", test.name, st)
		}
	}
}
