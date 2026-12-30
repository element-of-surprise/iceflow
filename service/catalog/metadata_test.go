package catalog_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/x509"
	"encoding/hex"
	"testing"

	iceberg "github.com/apache/iceberg-go"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
)

// signedMetadata seeds a two-snapshot catalog whose authorization the production verifier can authenticate.
func signedMetadata(t *testing.T) (*ggEnv, ed25519.PublicKey, genesisObject) {
	t.Helper()
	return signedMetadataEnv(t, ggOptions{})
}

// TestNativeRecoveryPoint separates catalog lineage inspection from native closure resolution on an isolated copy.
// The manifest list is empty; this checks its availability and format, not a backup of data rows or a writable restore.
func TestNativeRecoveryPoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e, pub, _ := signedMetadata(t)
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	items, manifest := seedManifestTable(t, e, e.tables.Items, list.Bytes())
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, items))
	e.fb.seed(ptr.Rel, ptr.Raw)
	sigs, err := signature.New(ctx, immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name        string
		omitList    bool
		changedRoot bool
		wantErr     bool
	}{
		{name: "Success: cold catalog and selected native closure agree"},
		{name: "Error: readable lineage but absent manifest list", omitList: true, wantErr: true},
		{name: "Error: readable lineage but different valid metadata bytes", changedRoot: true, wantErr: true},
	}
	for _, test := range tests {
		dst := coldRecoveryCatalog(t, e)
		copyObject := func(rel string, changed bool) {
			obj, ok := e.fb.object(rel)
			if !ok {
				t.Fatalf("%s: missing source object %s", test.name, rel)
			}
			data := obj.Data
			if changed {
				data = append(bytes.Clone(data), '\n')
			}
			dst.seed(rel, data)
		}
		copyObject(e.rel(items.Metadata.Location), test.changedRoot)
		if !test.omitList {
			copyObject(e.rel(manifest.Location), false)
		}
		client := struct{ tableio.ClosureSource }{dst.client("inspection", 1)}
		reader, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{Scope: e.scope, Clock: rcClock, Signatures: sigs, Get: client.Get})
		if err != nil {
			t.Fatal(err)
		}
		head, err := reader.Current(ctx)
		if err != nil || head.Snapshot.GetID().String() != e.ids[2] || head.Snapshot.GetParentID().String() != e.ids[1] {
			t.Fatalf("%s: expected copied head and parent link, got %v", test.name, err)
		}
		parent, err := reader.At(ctx, head.Snapshot.GetParentID())
		if err != nil || parent.GetID().String() != e.ids[1] {
			t.Fatalf("%s: expected readable parent, got %v", test.name, err)
		}
		onRoot := dst.on(fakeGet, e.rel(items.Metadata.Location))
		onList := dst.on(fakeGet, e.rel(manifest.Location))
		if len(dst.journal(fakeSent, onRoot))+len(dst.journal(fakeSent, onList)) != 0 {
			t.Fatalf("%s: catalog inspection fetched a native file", test.name)
		}
		resolver, err := tableio.NewClosureResolver(ctx, client, e.scope)
		if err != nil {
			t.Fatal(err)
		}
		refs, err := resolver.Resolve(ctx, catalog.ClosureArgs{Snapshot: head.Snapshot, Tables: immutable.NewSlice([]model.TableID{items.TableID})})
		if (err != nil) != test.wantErr || test.wantErr && refs.Len() != 0 {
			t.Fatalf("%s: got %d objects, err %v", test.name, refs.Len(), err)
		}
		wantLists := 1
		if test.changedRoot {
			wantLists = 0
		}
		if len(dst.journal(fakeSent, onRoot)) != 1 || len(dst.journal(fakeSent, onList)) != wantLists ||
			len(dst.journal(fakeSent, func(r fakeRequest) bool { return r.Op != fakeGet })) != 0 {
			t.Fatalf("%s: inspection did not follow the expected read-only path", test.name)
		}
		if !test.wantErr {
			want := map[catalog.ObjectRole]model.ObjectRef{catalog.RoleIcebergMetadata: items.Metadata, catalog.RoleIcebergManifestList: manifest}
			for _, obj := range refs.All() {
				if ref, ok := want[obj.Role]; !ok || ref != obj.Ref {
					t.Fatalf("%s: unexpected object %v", test.name, obj)
				}
				delete(want, obj.Role)
			}
			if len(want) != 0 {
				t.Fatalf("%s: missing objects %v", test.name, want)
			}
		}
	}
}

// coldRecoveryCatalog copies the fixture's current catalog/control records and published snapshot chain, but no
// native files. The new backend uses the same scope so the drill never rewrites an object reference.
func coldRecoveryCatalog(t *testing.T, e *ggEnv) *fakeBlob {
	t.Helper()
	dst := newFakeBlob(t, e.scope.Container, e.scope.Prefix)
	copyOne := func(rel string) {
		obj, ok := e.fb.object(rel)
		if !ok {
			t.Fatalf("source catalog object %s missing", rel)
		}
		dst.seed(rel, obj.Data)
	}
	for _, obj := range e.graph.Objects {
		copyOne(obj.Rel)
	}
	for _, snap := range e.snaps[1:] {
		copyOne(snap.Rel)
	}
	return dst
}

// signedMetadataEnv seeds the same signed chain at the caller's fixture epoch.
func signedMetadataEnv(t *testing.T, opts ggOptions) (*ggEnv, ed25519.PublicKey, genesisObject) {
	t.Helper()
	e := newGGEnv(t, opts)
	key := newTestSigner(t)
	der, err := x509.MarshalPKIXPublicKey(key.pub)
	if err != nil {
		t.Fatal(err)
	}
	digest := sha256.Sum256(der)
	key.kid = hex.EncodeToString(digest[:])
	e.trust.trustAs(key.kid, jwsAlg, key.pub)
	now := e.fb.clock.Now()
	g := newGenesisFixture(t, key, now, genesisOptions{Account: e.scope.Account, Container: e.scope.Container, Prefix: e.scope.Prefix})
	graph := g.initialized(t, now)
	for _, obj := range graph.Objects {
		e.fb.seed(obj.Rel, obj.Raw)
	}
	e.genesis, e.graph, e.snaps, e.ids = g, graph, []genesisObject{graph.Snapshot}, []string{graph.SnapshotID}
	head := e.publish(now, ggTable(e, e.tables.Items))
	e.fb.seed(head.Rel, head.Raw)
	return e, key.pub, head
}

// TestMetadataProviders distinguishes an omitted optional authenticator from an unusable supplied provider.
func TestMetadataProviders(t *testing.T) {
	t.Parallel()
	e := newRTEnv(t, rtOptions{})
	get := e.fb.client("metadata", 1).Get
	tests := []struct {
		name    string
		edit    func(*catalog.MetadataArgs)
		wantErr bool
	}{
		{"Success: authenticator omitted for metadata reads", nil, false},
		{"Error: typed nil verifier", func(a *catalog.MetadataArgs) { a.Signatures = (*rtSignatures)(nil) }, true},
		{"Error: typed nil authenticator", func(a *catalog.MetadataArgs) { a.Authenticator = (*rtAccess)(nil) }, true},
	}
	for _, test := range tests {
		args := catalog.MetadataArgs{Scope: e.args().Scope, Clock: rtClock, Get: get, Signatures: e.sigs}
		if test.edit != nil {
			test.edit(&args)
		}
		reader, err := catalog.NewMetadata(t.Context(), args)
		if (err != nil) != test.wantErr || (reader == nil) != test.wantErr || len(e.sent()) != 0 {
			t.Error(test.name, err)
		}
	}
}

// TestMetadataReader verifies a signed catalog with the production signature implementation and no control client.
// Both current and named reads check the current pointer. A cold reader with another trust key gets no view.
func TestMetadataReader(t *testing.T) {
	t.Parallel()
	e, pub, head := signedMetadata(t)
	get := e.fb.client("metadata-only", 1).Get
	tests := []struct {
		name    string
		pub     ed25519.PublicKey
		wantErr bool
	}{
		{"Success: current and historical catalog reads", pub, false},
		{"Error: wrong trust root", newTestSigner(t).pub, true},
	}

	for _, test := range tests {
		sigs, err := signature.New(t.Context(), immutable.NewSlice([]ed25519.PublicKey{test.pub}))
		if err != nil {
			t.Fatal(err)
		}
		reader, err := catalog.NewMetadata(t.Context(), catalog.MetadataArgs{
			Clock: rcClock, Scope: e.scope, Get: get, Signatures: sigs,
		})
		if err != nil {
			t.Fatal(err)
		}
		v, err := reader.Current(t.Context())
		if test.wantErr {
			if err == nil || !v.Snapshot.GetID().IsZero() {
				t.Fatalf("%s: got %v, %v", test.name, v.Snapshot.GetID(), err)
			}
			continue
		}
		if err != nil || v.Snapshot.GetID().String() != e.ids[1] || v.Snapshot.GetTables().Len() != 1 {
			t.Fatalf("%s: current %v, %v", test.name, v.Snapshot.GetID(), err)
		}
		parent := v.Snapshot.GetParentID()
		old, record, err := reader.AtRecord(t.Context(), parent)
		want := model.NewObjectKey(e.graph.Snapshot.Location, sha256.Sum256(e.graph.Snapshot.Raw))
		if err != nil || old.GetID() != parent || old.GetSequence() != 0 || record != want {
			t.Fatalf("%s: historical %v, %v", test.name, old.GetID(), err)
		}
		ptr := e.graph.Pointer
		e.fb.seed(ptr.Rel, ptr.Raw)
		old, record, err = reader.AtRecord(t.Context(), parent)
		if err == nil || !old.GetID().IsZero() || record != (model.ObjectKey{}) {
			t.Fatalf("%s: rollback returned historical data: %v, %v", test.name, old.GetID(), err)
		}
		e.fb.seed(head.Rel, head.Raw)
	}
}

// TestMetadataRecoveryPoint reads copied catalog bytes through a cold, GET-only reader with no source fallback.
// A coherent older pointer authenticates at the wrong head. A missing or misfiled snapshot prevents a current view,
// but omitting the lifetime registry or copying it before a cursor pin leaves both head and parent readable.
// This exercises metadata inspection only, not a consistent capture of a live namespace or a writable restore.
func TestMetadataRecoveryPoint(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e, pub, _ := signedMetadata(t)
	sigs, err := signature.New(ctx, immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name          string
		genesisOnly   bool
		omitHead      bool
		omitParent    bool
		staleHead     bool
		omitRegistry  bool
		staleRegistry bool
		wantErr       bool
	}{
		{name: "Success: cold copy has the expected head and parent"},
		{name: "Success: older coherent cut authenticates at a different head", genesisOnly: true},
		{name: "Error: current pointer copied without its snapshot", omitHead: true, wantErr: true},
		{name: "Error: complete copy contains genesis bytes at the expected head location", staleHead: true, wantErr: true},
		{name: "Error: current pointer and head copied without the genesis parent", omitParent: true, wantErr: true},
		{name: "Success: metadata inspection alone cannot detect an omitted lifetime registry", omitRegistry: true},
		{name: "Success: unchanged head cannot distinguish a registry copied before a cursor pin", staleRegistry: true},
	}
	for _, test := range tests {
		dst := newFakeBlob(t, e.scope.Container, e.scope.Prefix)
		var capturedRegistry []byte
		if test.staleRegistry {
			process := e.open()
			before, ok := e.fb.object(e.graph.Pointer.Rel)
			registry, present := e.fb.object(e.graph.Lifetimes.Rel)
			if !ok || !present || len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatal("expected current pointer and registry with no pins before capture")
			}
			capturedRegistry = registry.Data
			dst.seed(e.graph.Lifetimes.Rel, capturedRegistry)
			pinned, err := process.s.Pin(ctx, e.cursor(1, e.tables.Items.TableID))
			if err != nil {
				t.Fatal(err)
			}
			defer func() {
				if err := process.s.Release(ctx, catalog.ReleaseArgs{Registration: pinned.Registration}); err != nil {
					t.Error(err)
				}
			}()
			after, ok := e.fb.object(e.graph.Pointer.Rel)
			live := ggRegistry(t, e).Registrations
			if !ok || before.ETag != after.ETag || !bytes.Equal(before.Data, after.Data) ||
				len(live) != 1 || live[0].Id != pinned.Registration.ID.String() {
				t.Fatal("expected a registered cursor without a change to the catalog pointer")
			}
		}
		for _, obj := range e.graph.Objects {
			if test.omitParent && obj.Rel == e.graph.Snapshot.Rel || (test.omitRegistry || test.staleRegistry) && obj.Rel == e.graph.Lifetimes.Rel {
				continue
			}
			raw, ok := e.fb.object(obj.Rel)
			if !ok {
				t.Fatalf("%s: fixture object %s missing", test.name, obj.Rel)
			}
			if test.genesisOnly && obj.Rel == e.graph.Pointer.Rel {
				dst.seed(obj.Rel, e.graph.Pointer.Raw)
			} else {
				dst.seed(obj.Rel, raw.Data)
			}
		}
		if !test.omitHead && !test.genesisOnly {
			obj, ok := e.fb.object(e.snaps[1].Rel)
			if !ok {
				t.Fatal("fixture head snapshot missing")
			}
			data := obj.Data
			if test.staleHead {
				data = e.graph.Snapshot.Raw
			}
			dst.seed(e.snaps[1].Rel, data)
		}
		r, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{
			Scope: e.scope, Clock: rcClock, Signatures: sigs, Get: dst.client("inspection", 1).Get,
		})
		if err != nil {
			t.Fatal(err)
		}
		v, err := r.Current(ctx)
		if test.wantErr {
			if err == nil || !v.Snapshot.GetID().IsZero() {
				t.Fatalf("%s: got head %v, err %v", test.name, v.Snapshot.GetID(), err)
			}
			continue
		}
		if test.genesisOnly {
			if err != nil || v.Snapshot.GetID().String() != e.ids[0] || v.Snapshot.GetID().String() == e.ids[1] {
				t.Fatalf("%s: older head %v, err %v", test.name, v.Snapshot.GetID(), err)
			}
			continue
		}
		if err != nil || v.Snapshot.GetID().String() != e.ids[1] || v.Snapshot.GetParentID().String() != e.ids[0] {
			t.Fatalf("%s: unexpected head or parent: %v, %v, %v", test.name, v.Snapshot.GetID(), v.Snapshot.GetParentID(), err)
		}
		parent, err := r.At(ctx, v.Snapshot.GetParentID())
		if err != nil || parent.GetID().String() != e.ids[0] || parent.GetSequence() != 0 {
			t.Fatalf("%s: historical view %v, err %v", test.name, parent.GetID(), err)
		}
		if test.omitRegistry {
			if _, present := dst.object(e.graph.Lifetimes.Rel); present {
				t.Fatal("metadata inspection reconstructed the omitted lifetime registry")
			}
		}
		if test.staleRegistry {
			got, ok := dst.object(e.graph.Lifetimes.Rel)
			if !ok || !bytes.Equal(got.Data, capturedRegistry) {
				t.Fatal("expected the inspected copy to retain the pre-pin registry bytes")
			}
		}
	}
}
