package catalog_test

// Self-checks of the rcEnv support. They show the providers decide and record truthfully and that an env composes
// with the catalog's implemented StageB methods. They are not acceptance tests of publication, resolution or GC.

import (
	"crypto/sha256"
	"maps"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/immutable"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// rcKind returns the location of an object of kind in root's closure.
func rcKind(t *testing.T, e *rcEnv, root model.ObjectRef, kind string) string {
	t.Helper()
	refs, err := e.closure.objects.resolve(t.Context(), root)
	if err != nil {
		t.Fatalf("rcKind: %v", err)
	}
	for _, ref := range refs {
		e.closure.objects.mu.Lock()
		k := e.closure.objects.objects[ref.Location].Kind
		e.closure.objects.mu.Unlock()
		if k == kind {
			return ref.Location
		}
	}
	t.Fatalf("rcKind: no %s object in the closure of %s", kind, root.Location)
	return ""
}

func TestRCClosure(t *testing.T) {
	t.Parallel()
	orders := func(c closureTables) []testBinding { return []testBinding{c.OrdersV1} }
	tests := []struct {
		name string
		// tables are the snapshot's tables; ask, when set, is what is resolved instead of all of them.
		tables func(c closureTables) []testBinding
		ask    func(c closureTables) []model.TableID
		// unsized drops the metadata roots' sizes, as a decoded snapshot reference may.
		unsized   bool
		fault     func(t *testing.T, e *rcEnv)
		wantRoles map[catalog.ObjectRole]int
		wantErr   bool
		wantType  errors.Type
		perm      rcPermanence
	}{
		{
			name:   "Success: one table's complete closure",
			tables: orders,
			wantRoles: map[catalog.ObjectRole]int{
				catalog.RoleIcebergMetadata: 1, catalog.RoleIcebergManifestList: 1, catalog.RoleIcebergManifest: 1,
				catalog.RoleData: 2, catalog.RoleIndexManifest: 1, catalog.RoleIndexRun: 1,
			},
		},
		{
			name:   "Success: a successor's closure includes the objects it shares",
			tables: func(c closureTables) []testBinding { return []testBinding{c.OrdersV2} },
			wantRoles: map[catalog.ObjectRole]int{
				catalog.RoleIcebergMetadata: 1, catalog.RoleIcebergManifestList: 1, catalog.RoleIcebergManifest: 2,
				catalog.RoleData: 3, catalog.RoleIndexManifest: 1, catalog.RoleIndexRun: 1,
			},
		},
		{
			name:   "Success: two tables' closures are unioned",
			tables: func(c closureTables) []testBinding { return []testBinding{c.OrdersV1, c.Items} },
			wantRoles: map[catalog.ObjectRole]int{
				catalog.RoleIcebergMetadata: 2, catalog.RoleIcebergManifestList: 2, catalog.RoleIcebergManifest: 2,
				catalog.RoleData: 3, catalog.RoleIndexManifest: 1, catalog.RoleIndexRun: 1,
			},
		},
		{
			name:      "Success: only the asked table is resolved",
			tables:    func(c closureTables) []testBinding { return []testBinding{c.OrdersV1, c.Items} },
			ask:       func(c closureTables) []model.TableID { return []model.TableID{c.Items.TableID} },
			wantRoles: map[catalog.ObjectRole]int{catalog.RoleIcebergMetadata: 1, catalog.RoleIcebergManifestList: 1, catalog.RoleIcebergManifest: 1, catalog.RoleData: 1},
		},
		{
			name:      "Success: no tables have an empty closure",
			tables:    func(closureTables) []testBinding { return nil },
			wantRoles: map[catalog.ObjectRole]int{},
		},
		{
			name:    "Success: an unsized root resolves exact sizes",
			tables:  orders,
			unsized: true,
			wantRoles: map[catalog.ObjectRole]int{
				catalog.RoleIcebergMetadata: 1, catalog.RoleIcebergManifestList: 1, catalog.RoleIcebergManifest: 1,
				catalog.RoleData: 2, catalog.RoleIndexManifest: 1, catalog.RoleIndexRun: 1,
			},
		},
		{
			name:     "Error: a table the snapshot does not have",
			tables:   orders,
			ask:      func(c closureTables) []model.TableID { return []model.TableID{c.Items.TableID} },
			wantErr:  true,
			wantType: errors.TypeInvalidArgument,
			perm:     rcPermanent,
		},
		{
			name:   "Error: a lost data file fails the closure instead of shortening it",
			tables: orders,
			fault: func(t *testing.T, e *rcEnv) {
				e.closure.objects.drop(rcKind(t, e, e.tables.OrdersV1.Metadata, "data"))
			},
			wantErr:  true,
			wantType: errors.TypeObjectUnavailable,
		},
		{
			name:   "Error: a manifest whose bytes changed is corrupt",
			tables: orders,
			fault: func(t *testing.T, e *rcEnv) {
				e.closure.objects.replace(rcKind(t, e, e.tables.OrdersV1.Metadata, "manifest"), []byte(closureHeader+"manifest other\n"))
			},
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		tables := map[model.TableName]model.ImTable{}
		var ids []model.TableID
		for _, b := range test.tables(e.tables) {
			root := b.Metadata
			if test.unsized {
				root.Size = 0
			}
			name := model.NewTableName(b.Namespace, b.Table)
			tables[name] = (&model.Table{Name: name, ID: b.TableID, Metadata: root}).Immutable()
			ids = append(ids, b.TableID)
		}
		if test.ask != nil {
			ids = test.ask(e.tables)
		}
		snapshot := (&model.CatalogSnapshot{ID: model.SnapshotID(uuid.New()), Tables: tables}).Immutable()
		if test.fault != nil {
			test.fault(t, e)
		}

		got, err := e.closure.Resolve(t.Context(), catalog.ClosureArgs{Snapshot: snapshot, Tables: immutable.NewSlice(ids)})
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCClosure(%s): %s", test.name, msg)
			continue
		}
		if err != nil {
			continue
		}

		roles := map[catalog.ObjectRole]int{}
		var locations []string
		for _, o := range got.All() {
			roles[o.Role]++
			locations = append(locations, o.Ref.Location)
			// Each reference must describe the bytes actually stored in Blob, not only the resolver's own copy.
			rel, err := genesisRel(e.genesis.Scope, o.Ref.Location)
			if err != nil {
				t.Errorf("TestRCClosure(%s): %s is outside the scope: %v", test.name, o.Ref.Location, err)
				continue
			}
			stored, ok := e.fb.object(rel)
			switch {
			case !ok:
				t.Errorf("TestRCClosure(%s): %s is not stored", test.name, o.Ref.Location)
			case sha256.Sum256(stored.Data) != o.Ref.Digest || int64(len(stored.Data)) != o.Ref.Size:
				t.Errorf("TestRCClosure(%s): %s is not the stored object's digest and size", test.name, o.Ref.Location)
			default:
				kind, _, err := closureDeps(stored.Data)
				if err != nil || rcRoles[kind] != o.Role {
					t.Errorf("TestRCClosure(%s): %s has role %v, but its bytes declare %q", test.name, o.Ref.Location, o.Role, kind)
				}
			}
		}
		if !maps.Equal(roles, test.wantRoles) {
			t.Errorf("TestRCClosure(%s): got roles %v, want %v", test.name, roles, test.wantRoles)
		}
		if !slices.IsSorted(locations) || len(slices.Compact(slices.Clone(locations))) != len(locations) {
			t.Errorf("TestRCClosure(%s): got locations %v, want them sorted without duplicates", test.name, locations)
		}
		for _, b := range test.tables(e.tables) {
			if test.ask == nil && !slices.Contains(locations, b.Metadata.Location) {
				t.Errorf("TestRCClosure(%s): the closure omits root %s", test.name, b.Metadata.Location)
			}
		}
	}
}

func TestRCEnvBootstrap(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name      string
		untrusted bool
		wantErr   bool
		wantType  errors.Type
		perm      rcPermanence
	}{
		{name: "Success: a trusted genesis initializes the catalog every process reads"},
		{
			name:      "Error: an untrusted signer initializes nothing",
			untrusted: true,
			wantErr:   true,
			wantType:  errors.TypeCorruptMetadata,
			perm:      rcPermanent,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{untrusted: test.untrusted})
		p := e.open()
		v, err := p.s.Bootstrap(t.Context(), catalog.GenesisArgs{
			Authorization: rcRef(t, e.genesis.AuthObject), Generation: rcRef(t, e.genesis.GenObject),
			Snapshot: model.SnapshotID(uuid.New()),
		})
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCEnvBootstrap(%s): %s", test.name, msg)
			continue
		}

		checks := e.sigs.calls()
		if len(checks) == 0 {
			t.Errorf("TestRCEnvBootstrap(%s): no signature was verified", test.name)
		}
		for _, c := range checks {
			if c.KeyID != e.genesis.Signer.kid {
				t.Errorf("TestRCEnvBootstrap(%s): got a signature check of key %q, want %q", test.name, c.KeyID, e.genesis.Signer.kid)
			}
		}
		if lines := rcBodies(e); len(lines) != 0 {
			t.Errorf("TestRCEnvBootstrap(%s): %v", test.name, lines)
		}
		if err != nil {
			if _, ok := e.fb.object("catalog/current.pb"); ok {
				t.Errorf("TestRCEnvBootstrap(%s): a refused genesis wrote the current pointer", test.name)
			}
			continue
		}

		q := e.open()
		got, err := q.s.Current(t.Context())
		switch {
		case err != nil:
			t.Errorf("TestRCEnvBootstrap(%s): Current through another process: %v", test.name, err)
		case got.ETag != v.ETag || got.Snapshot.GetID() != v.Snapshot.GetID():
			t.Errorf("TestRCEnvBootstrap(%s): another process read %s/%s, want %s/%s", test.name, got.Snapshot.GetID(), got.ETag, v.Snapshot.GetID(), v.ETag)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestRCEnvBootstrap(%s): %s", test.name, msg)
		}
	}
}

func TestRCEnvAttach(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name     string
		reuse    bool
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: a fresh incarnation attaches"},
		{name: "Error: a restart reusing an incarnation is refused", reuse: true, wantErr: true, wantType: errors.TypeInvalidArgument, perm: rcPermanent},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		first := e.open()
		incarnation := uuid.New().String()
		if test.reuse {
			incarnation = first.incarnation
		}
		p, err := e.attach(incarnation)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCEnvAttach(%s): %s", test.name, msg)
			continue
		}
		if err == nil && (p.client != "catalog-ch2" || p.incarnation != incarnation) {
			t.Errorf("TestRCEnvAttach(%s): got client %q incarnation %s, want catalog-ch2 and %s", test.name, p.client, p.incarnation, incarnation)
		}
	}
}

func TestRCEnvPin(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name   string
		writer bool
		// denied withholds the principal's read and execute grants.
		denied   bool
		prepare  func(e *rcEnv, p, other rcProcess)
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{name: "Success: a cursor is checked against the view it pins"},
		{name: "Error: a cursor without read access", denied: true, wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent},
		{name: "Success: a writer is admitted by its own process's publisher authority", writer: true},
		{
			name:   "Error: a writer whose process's publisher authority is revoked",
			writer: true,
			prepare: func(e *rcEnv, p, _ rcProcess) {
				e.pubs.policy.revoke(e.pubs.process(p.incarnation))
			},
			wantErr: true, wantType: errors.TypeUnauthorized, perm: rcPermanent,
		},
		{
			name:   "Success: another process's revocation does not refuse a writer",
			writer: true,
			prepare: func(e *rcEnv, _, other rcProcess) {
				e.pubs.policy.revoke(e.pubs.process(other.incarnation))
			},
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p, other := e.open(), e.open()
		v := e.bootstrap(p)
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		var cmd model.FrozenCommand
		args := catalog.PinArgs{
			Kind: catalog.PinCursor, Deadline: now.Add(5 * time.Minute),
			Credential: e.access.credential(principal), Principal: principal,
		}
		if !test.denied {
			e.access.policy.allow(principal, "read")
		}
		if test.writer {
			cmd = rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
			if !test.denied {
				e.access.policy.allow(principal, cmd.Kind())
			}
			id, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
				Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
			})
			if err != nil {
				t.Fatalf("TestRCEnvPin(%s): Identify: %v", test.name, err)
			}
			ticket, err := p.s.Reserve(t.Context(), catalog.ReserveArgs{
				Identity: id, Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(4 * time.Minute),
			})
			if err != nil {
				t.Fatalf("TestRCEnvPin(%s): Reserve: %v", test.name, err)
			}
			args = catalog.PinArgs{
				Kind: catalog.PinWriter, Deadline: now.Add(3 * time.Minute), Credential: e.access.credential(principal),
				Identity: &id, Command: cmd, Plan: &catalog.ExecutionPlan{}, Reservation: &ticket,
			}
		}
		if test.prepare != nil {
			test.prepare(e, p, other)
		}
		accessBefore, pubsBefore := len(e.access.calls()), len(e.pubs.checks())

		pinned, err := p.s.Pin(t.Context(), args)
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestRCEnvPin(%s): %s", test.name, msg)
			continue
		}
		if lines := rcBodies(e); len(lines) != 0 {
			t.Errorf("TestRCEnvPin(%s): %v", test.name, lines)
		}
		if len(e.closure.calls()) != 0 {
			t.Errorf("TestRCEnvPin(%s): a pin of a catalog without tables resolved a closure", test.name)
		}
		if err != nil {
			continue
		}

		if pinned.View.ETag != v.ETag || pinned.View.Snapshot.GetID() != v.Snapshot.GetID() {
			t.Errorf("TestRCEnvPin(%s): pinned %s/%s, want the genesis view %s/%s", test.name, pinned.View.Snapshot.GetID(), pinned.View.ETag, v.Snapshot.GetID(), v.ETag)
		}
		read := false
		for _, c := range e.access.calls()[accessBefore:] {
			if c.Op == "read" && c.Principal == principal && c.Current.GetID() == v.Snapshot.GetID() && c.Err == nil {
				read = true
			}
		}
		if !read {
			t.Errorf("TestRCEnvPin(%s): no allowed read check of the pinned view: %+v", test.name, e.access.calls()[accessBefore:])
		}
		pubs := e.pubs.checks()[pubsBefore:]
		if !test.writer {
			if len(pubs) != 0 {
				t.Errorf("TestRCEnvPin(%s): a cursor asked %d publisher checks, want none", test.name, len(pubs))
			}
			continue
		}
		if len(pubs) == 0 {
			t.Errorf("TestRCEnvPin(%s): a writer was admitted without a publisher check", test.name)
			continue
		}
		last := pubs[len(pubs)-1]
		switch {
		case last.Stage != catalog.StageAdmission:
			t.Errorf("TestRCEnvPin(%s): got publisher stage %v, want admission", test.name, last.Stage)
		case last.Incarnation != p.incarnation:
			t.Errorf("TestRCEnvPin(%s): got publisher incarnation %s, want %s", test.name, last.Incarnation, p.incarnation)
		case last.Current.ETag != pinned.View.ETag || last.Base.ETag != pinned.View.ETag:
			t.Errorf("TestRCEnvPin(%s): the publisher check saw %s/%s, want the pinned view %s", test.name, last.Base.ETag, last.Current.ETag, pinned.View.ETag)
		case last.Command.Key() != cmd.Key():
			t.Errorf("TestRCEnvPin(%s): the publisher check is of command %q, want %q", test.name, last.Command.Key(), cmd.Key())
		case pinned.Registration.Incarnation != p.incarnation:
			t.Errorf("TestRCEnvPin(%s): got registration incarnation %s, want %s", test.name, pinned.Registration.Incarnation, p.incarnation)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestRCEnvPin(%s): %s", test.name, msg)
		}
	}
}
