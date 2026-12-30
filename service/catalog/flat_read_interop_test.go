//go:build iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/json"
	"io/fs"
	"os"
	"os/exec"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/cache"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// TestNativeRecoveryInventory compares two tables' combined closure in a cold copy against the independent writer's
// file identities. An older second root padded to the selected length cannot yield even the first table's closure.
// Replacing Parquet bytes at
// unchanged lengths does not alter catalog lineage or Iceberg manifest references. Omitting or truncating a file returns
// no closure. All retained manifest lists and their manifests must also resolve with the correct roles, even when
// every data file is intact. This is not a consistent live capture.
func TestNativeRecoveryInventory(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e, pub, _ := signedMetadata(t)
	var written []model.ObjectRef
	_, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), history: &written})
	oldPeer, peer := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.OrdersV2, dir: t.TempDir(), profile: "right", history: &written})
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, current), ggTable(e, peer))
	e.fb.seed(ptr.Rel, ptr.Raw)
	written = append(written, current.Metadata, peer.Metadata)
	var historicalList string
	lists := make(map[string]bool)
	for _, root := range []model.ObjectRef{current.Metadata, peer.Metadata} {
		obj, ok := e.fb.object(e.rel(root.Location))
		if !ok {
			t.Fatal("missing writer metadata")
		}
		meta, err := table.ParseMetadataBytes(obj.Data)
		if err != nil || meta.CurrentSnapshot() == nil {
			t.Fatalf("writer metadata lacks current snapshot: %v", err)
		}
		for _, snap := range meta.Snapshots() {
			lists[snap.ManifestList] = true
			if root == current.Metadata && snap.SnapshotID != meta.CurrentSnapshot().SnapshotID && snap.ManifestList != meta.CurrentSnapshot().ManifestList {
				historicalList = snap.ManifestList
			}
		}
	}
	if historicalList == "" {
		t.Fatal("writer metadata lacks a separate retained historical manifest list")
	}
	sigs, err := signature.New(ctx, immutable.NewSlice([]ed25519.PublicKey{pub}))
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name, fault string
		wantKind    pb.ErrorKind
	}{
		{"Success: every resolved object matches the independent writer", "", 0},
		{"Error: older second table root cannot complete the selected inventory", "stale-peer", pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: same-length replacement disagrees with writer inventory", "replace", 0},
		{"Error: one missing Parquet file prevents recovery", "omit", pb.ErrorKind_ERROR_KIND_NOT_FOUND},
		{"Error: one shortened Parquet file contradicts its manifest", "truncate", pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: omitted historical manifest list prevents complete recovery", "omit-history", pb.ErrorKind_ERROR_KIND_NOT_FOUND},
		{"Error: unreadable historical manifest list prevents complete recovery", "corrupt-history", pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: intact lists refer to a missing manifest", "omit-manifest", pb.ErrorKind_ERROR_KIND_NOT_FOUND},
		{"Error: intact lists refer to a shortened manifest", "truncate-manifest", pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
	}
	for _, test := range tests {
		dst := coldRecoveryCatalog(t, e)
		inventory := make(map[string]model.ObjectRef, len(written))
		var damaged string
		for _, ref := range written {
			rel := e.rel(ref.Location)
			src, ok := e.fb.object(rel)
			if !ok || int64(len(src.Data)) != ref.Size || sha256.Sum256(src.Data) != ref.Digest {
				t.Fatalf("%s: source no longer matches independent inventory at %s", test.name, rel)
			}
			data := src.Data
			if test.fault == "stale-peer" && ref == peer.Metadata {
				prior, ok := e.fb.object(e.rel(oldPeer.Metadata.Location))
				if !ok || len(prior.Data) > len(data) || oldPeer.Metadata.Digest == peer.Metadata.Digest {
					t.Fatal("expected distinct prior peer metadata no larger than the selected root")
				}
				damaged = dst.name(rel)
				data = append(bytes.Clone(prior.Data), bytes.Repeat([]byte(" "), len(data)-len(prior.Data))...)
				older, err := table.ParseMetadataBytes(data)
				if err != nil || older.CurrentSnapshot() == nil || int64(len(data)) != ref.Size || sha256.Sum256(data) == ref.Digest {
					t.Fatal("substituted metadata must parse at the selected length with a different digest", err)
				}
			}
			if strings.HasSuffix(rel, ".avro") && !lists[ref.Location] && damaged == "" {
				switch test.fault {
				case "omit-manifest":
					damaged = dst.name(rel)
					continue
				case "truncate-manifest":
					damaged = dst.name(rel)
					data = data[:len(data)-1]
				}
			}
			if ref.Location == historicalList && (test.fault == "omit-history" || test.fault == "corrupt-history") {
				damaged = dst.name(rel)
				if test.fault == "omit-history" {
					continue
				}
				data = bytes.Clone(data)
				data[0] ^= 1
			}
			if strings.HasSuffix(rel, ".parquet") {
				switch test.fault {
				case "replace":
					data = bytes.Clone(data)
					data[0] ^= 1
				case "omit", "truncate":
					if damaged == "" {
						damaged = dst.name(rel)
						if test.fault == "omit" {
							continue
						}
						data = data[:len(data)-1]
					}
				}
			}
			dst.seed(rel, data)
			inventory[ref.Location] = ref
		}
		source := struct{ tableio.ClosureSource }{dst.client("inspection", 1)}
		r, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{Scope: e.scope, Clock: rcClock, Signatures: sigs, Get: source.Get})
		if err != nil {
			t.Fatal(err)
		}
		view, err := r.Current(ctx)
		if err != nil || view.Snapshot.GetID().String() != e.ids[2] || view.Snapshot.GetParentID().String() != e.ids[1] {
			t.Fatalf("%s: expected selected head and parent, got %v", test.name, err)
		}
		resolver, err := tableio.NewClosureResolver(ctx, source, e.scope)
		if err != nil {
			t.Fatal(err)
		}
		refs, err := resolver.Resolve(ctx, catalog.ClosureArgs{Snapshot: view.Snapshot, Tables: immutable.NewSlice([]model.TableID{current.TableID, peer.TableID})})
		if len(dst.journal(fakeSent, func(r fakeRequest) bool { return r.Op != fakeGet })) != 0 {
			t.Fatalf("%s: recovery inspection dispatched a non-GET request", test.name)
		}
		if test.wantKind != 0 {
			reads := dst.journal(fakeSent, func(r fakeRequest) bool { return r.Op == fakeGet && r.Name == damaged })
			if err == nil || errors.Details(err).GetKind() != test.wantKind || refs.Len() != 0 || len(reads) != 1 {
				t.Fatalf("%s: damaged file read %d times, returned %d objects, err %v", test.name, len(reads), refs.Len(), err)
			}
			if test.fault == "stale-peer" && len(dst.journal(fakeSent, dst.on(fakeGet, e.rel(historicalList)))) != 1 {
				t.Fatal("second-table refusal did not exercise the first table's historical closure")
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: cannot resolve native objects: %v", test.name, err)
		}
		dataFiles := 0
		for _, obj := range refs.All() {
			role := catalog.RoleIcebergManifest
			switch {
			case obj.Ref.Location == current.Metadata.Location || obj.Ref.Location == peer.Metadata.Location:
				role = catalog.RoleIcebergMetadata
			case lists[obj.Ref.Location]:
				role = catalog.RoleIcebergManifestList
			case strings.HasSuffix(obj.Ref.Location, ".parquet"):
				role = catalog.RoleData
				dataFiles++
			}
			want, ok := inventory[obj.Ref.Location]
			replaced := role == catalog.RoleData && test.fault == "replace"
			if !ok || obj.Role != role || obj.Ref.Size != want.Size || (obj.Ref.Digest != want.Digest) != replaced {
				t.Fatalf("%s: unexpected inventory comparison at %s", test.name, obj.Ref.Location)
			}
			delete(inventory, obj.Ref.Location)
		}
		for loc := range inventory {
			t.Fatalf("%s: retained fixture object was not resolved: %s", test.name, loc)
		}
		if dataFiles == 0 {
			t.Fatalf("%s: expected reachable Parquet files", test.name)
		}
	}
}

// flatRoots seeds the independent PyIceberg writer's local objects under their original managed names and
// returns two catalog bindings with the writer's actual UUID and exact metadata digests.
func flatRoots(t *testing.T, e *ggEnv, partitioned bool) (testBinding, testBinding) {
	t.Helper()
	return writeFlatRoots(t, e, partitioned, t.TempDir(), nil)
}

// writeFlatRoots writes the independent table under dir, an empty directory the caller exclusively owns, and
// mirrors its exact native bytes into the fixture catalog's Blob store. A non-nil IPC stream selects the offline
// operator-supplied table instead of the built-in table; its initial snapshot can be empty.
func writeFlatRoots(t *testing.T, e *ggEnv, partitioned bool, dir string, ipc []byte) (testBinding, testBinding) {
	t.Helper()
	return writeNamedFlatRoots(t, e, flatWriter{partitioned: partitioned, dir: dir, ipc: ipc, binding: e.tables.Items})
}

// flatWriter supplies the independently written table's selected source data, managed name and private directory.
type flatWriter struct {
	binding     testBinding
	dir         string
	profile     string
	ipc         []byte
	partitioned bool
	// history optionally records the independent writer's physical Avro and Parquet output, not catalog reachability.
	history *[]model.ObjectRef
}

// writeNamedFlatRoots writes an items or orders fixture under its real catalog name and native location.
func writeNamedFlatRoots(t *testing.T, e *ggEnv, src flatWriter) (testBinding, testBinding) {
	t.Helper()
	dir, ipc, b := src.dir, src.ipc, src.binding
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	base := strings.TrimSuffix(genesisLocation(e.genesis.Scope, ""), "/")
	args := []string{"../testing/iceberg/manifest_fixture.py", dir, "protected-flat", base}
	if ipc != nil {
		args[2] = "local-import"
	} else if src.profile != "" {
		args[2] = "protected-join"
		args = append(args, b.Table, src.profile)
	} else if src.partitioned {
		args = append(args, "long-identity")
	}
	cmd := exec.CommandContext(t.Context(), python, args...)
	cmd.Stdin = bytes.NewReader(ipc)
	var diagnostics bytes.Buffer
	cmd.Stderr = &diagnostics
	out, err := cmd.Output()
	if err != nil {
		if ipc != nil {
			t.Fatalf("offline Iceberg import failed: %v", err)
		}
		t.Fatalf("independent table writer: %v: %s", err, &diagnostics)
	}
	var oracle struct{ UUID, Old, Current string }
	if err := json.Unmarshal(out, &oracle); err != nil {
		t.Fatal(err)
	}
	b.TableID = modelID(t, model.ParseTableID, oracle.UUID)
	refs := map[string]model.ObjectRef{}
	root := os.DirFS(dir)
	sub := e.genesis.Scope.Prefix
	if sub == "" {
		sub = "."
	}
	root, err = fs.Sub(root, sub)
	if err != nil {
		t.Fatal(err)
	}
	if err := fs.WalkDir(root, ".", func(rel string, ent fs.DirEntry, err error) error {
		if err != nil || ent.IsDir() {
			return err
		}
		data, err := fs.ReadFile(root, rel)
		if err != nil {
			return err
		}
		loc := genesisLocation(e.genesis.Scope, rel)
		refs[loc] = model.ObjectRef{Location: loc, Digest: sha256.Sum256(data), Size: int64(len(data))}
		if src.history != nil && (strings.HasSuffix(rel, ".avro") || strings.HasSuffix(rel, ".parquet")) {
			*src.history = append(*src.history, refs[loc])
		}
		e.fb.seed(rel, data)
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	old := b
	old.Metadata, b.Metadata = refs[oracle.Old], refs[oracle.Current]
	if old.Metadata.Size == 0 || b.Metadata.Size == 0 || ipc == nil && old.Metadata == b.Metadata {
		t.Fatal("fixture lacks two distinct metadata files")
	}
	return old, b
}

// flatReadManager connects a native table manager to the fixture's verified cache.
func flatReadManager(t *testing.T, e *ggEnv) *tableio.Manager {
	t.Helper()
	store := e.fb.client(crClient, 1)
	c, err := cache.New(t.Context(), cache.Args{Store: store, MemoryBytes: sizes.MiB, Entries: 64,
		Handles: 2, Flights: 1, Waiters: 2, FetchTimeout: fakeGuard})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := c.Close(context.WithoutCancel(t.Context())); err != nil {
			t.Error(err)
		}
	})
	m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: c, UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	return m
}

// TestProtectedFlatTable reads complete historical and current PyIceberg tables through actual catalog
// registrations, role-bound cache borrows and verified immutable bytes. Revoked access returns no warmed rows.
func TestProtectedFlatTable(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, head := flatRoots(t, e, false)
	for _, b := range []testBinding{old, head} {
		p := e.publish(e.fb.clock.Now(), ggTable(e, b))
		e.fb.seed(p.Rel, p.Raw)
	}
	p := attachTableResolver(t, e)
	m := flatReadManager(t, e)
	pin := e.cursor(4, head.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	tests := []struct {
		name      string
		version   int
		want      []int64
		warm      bool
		wantError bool
	}{
		{"Success: current excludes deleted file", 4, []int64{2}, false, false},
		{"Success: historical reads both files", 3, []int64{1, 2}, false, false},
		{"Success: current scan reborrows warmed bytes", 4, []int64{2}, true, false},
		{"Error: revoked caller cannot reuse a warm scan", 4, nil, true, true},
	}

	for _, test := range tests {
		sid := modelID(t, model.ParseSnapshotID, e.ids[test.version])
		s, err := p.s.At(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		tab, ok := s.GetTables().Get(model.NewTableName(head.Namespace, head.Table))
		if !ok {
			t.Fatalf("%s: missing catalog binding", test.name)
		}
		if test.wantError {
			e.access.policy.revoke(pin.Principal)
		}
		before := crGets(e)
		got, err := m.ReadFlatTable(ctx, p.s, tableio.MetadataRead{Table: tab, Snapshot: sid, Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second})
		if test.wantError {
			if got.Batch.Wire() != nil || got.Schema.Wire() != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
				t.Fatalf("%s: got data or wrong refusal: %v", test.name, err)
			}
		} else {
			b := got.Batch.Wire()
			if err != nil || len(b.GetSchema().GetColumns()) != 1 || b.Schema.Columns[0].Label != "id" {
				t.Fatalf("%s: got %v, %v", test.name, b, err)
			}
			var values []int64
			for _, r := range b.Rows {
				values = append(values, r.Values[0].GetInteger())
			}
			slices.Sort(values)
			if !slices.Equal(values, test.want) {
				t.Fatalf("%s: got %v, want %v", test.name, values, test.want)
			}
		}
		if _, live := ptRegistrations(t, e); live != 0 || test.warm && crGets(e) != before {
			t.Fatalf("%s: %d live registrations, %d new fills", test.name, live, crGets(e)-before)
		}
	}
}

// TestProtectedFlatPages advances the catalog between opening two readers, then checks each scan's own rows,
// revocation on replay, and retained release ownership after an interrupted close.
func TestProtectedFlatPages(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	old, head := flatRoots(t, e, false)
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, old))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	m := flatReadManager(t, e)
	pin := e.cursor(3, old.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	open := func(version int) *query.FlatPages {
		sid := modelID(t, model.ParseSnapshotID, e.ids[version])
		s, err := p.s.At(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		tab, ok := s.GetTables().Get(model.NewTableName(old.Namespace, old.Table))
		if !ok {
			t.Fatal("missing selected table")
		}
		ref := e.snaps[version]
		pages, err := query.OpenFlatPages(ctx, query.FlatPageArgs{Tables: m, Store: p.s, Rows: 1, Bytes: 1024,
			Read: tableio.MetadataRead{Table: tab, Snapshot: sid, Record: model.NewObjectKey(ref.Location, sha256.Sum256(ref.Raw)),
				Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}})
		if err != nil {
			t.Fatal(err)
		}
		return pages
	}
	history := open(3)
	ptr = e.publish(e.fb.clock.Now(), ggTable(e, head))
	e.fb.seed(ptr.Rel, ptr.Raw)
	current := open(4)
	fetch := func(r *query.FlatPages, n uint64, eof bool) int64 {
		v, err := r.Fetch(ctx, pin.Credential, n)
		if err != nil || v.Page != n || v.Eof != eof || len(v.Batch.GetRows()) != 1 {
			t.Fatalf("page %d: %v, %v", n, v, err)
		}
		return v.Batch.Rows[0].Values[0].GetInteger()
	}
	values := []int64{fetch(history, 0, false), fetch(history, 1, true)}
	slices.Sort(values)
	if !slices.Equal(values, []int64{1, 2}) || fetch(current, 0, true) != 2 {
		t.Fatal("materialized pages lost their catalog selection")
	}
	e.access.policy.revoke(pin.Principal)
	if v, err := history.Fetch(ctx, pin.Credential, 1); v != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNAUTHORIZED {
		t.Fatalf("revoked replay: %v, %v", v, err)
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := history.Close(ended); err == nil {
		t.Fatal("interrupted release succeeded")
	}
	if _, live := ptRegistrations(t, e); live != 2 {
		t.Fatalf("interrupted release: %d live registrations", live)
	}
	if err := errors.Join(history.Close(ctx), current.Close(ctx)); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatalf("close left %d registrations", live)
	}
}

// TestProtectedFlatCapacity exercises both bounds across copies of a pool. EOF and a failed release still
// occupy capacity; close retries through cursor copies must not refund a replacement's place.
func TestProtectedFlatCapacity(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	_, head := flatRoots(t, e, false)
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, head))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	m := flatReadManager(t, e)
	a, d := e.cursor(3, head.TableID), e.cursor(3, head.TableID)
	b := a
	b.Principal.TenantID = d.Principal.TenantID
	b.Credential = e.access.credential(b.Principal)
	e.access.policy.allow(b.Principal, "read")
	ctx := auth.WithPrincipal(t.Context(), a.Principal)
	s, err := p.s.At(ctx, a.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	tab, ok := s.GetTables().Get(model.NewTableName(head.Namespace, head.Table))
	if !ok {
		t.Fatal("missing selected table")
	}
	r := query.FlatPageArgs{Tables: m, Store: p.s, Rows: 1, Bytes: 1024, Read: tableio.MetadataRead{
		Table: tab, Snapshot: a.Snapshot, Deadline: a.Deadline, CloseTimeout: time.Second}}
	pool, err := query.NewFlatPagePool(ctx, 1, 2)
	if err != nil {
		t.Fatal(err)
	}
	alias := *pool
	open := func(owner model.Principal, credential auth.Credential, want errors.Type) *query.FlatPages {
		call := auth.WithPrincipal(t.Context(), owner)
		r.Read.Credential = credential
		v, err := pool.Open(call, r)
		if want == 0 {
			if err != nil || v == nil {
				t.Fatalf("open: %v", err)
			}
			return v
		}
		if v != nil || fakeTypeOf(err) != want {
			t.Fatalf("open refusal: %v, %v; want %v", v, err, want)
		}
		return nil
	}
	// Hold an open before it can register or materialize. A pool copy must already see its reservation.
	begin, abort, leave := make(chan struct{}), make(chan struct{}), make(chan struct{})
	e.access.use(flatHeldAuth{AccessChecker: &rcAccess{policy: e.access.policy}, started: begin, stopped: abort, finish: leave})
	pending, interrupt := context.WithCancel(ctx)
	opening := r
	opening.Read.Credential = a.Credential
	workers := context.Pool(ctx).Default().Group()
	workers.Go(ctx, func(context.Context) error {
		v, err := alias.Open(pending, opening)
		if v != nil || err == nil {
			return errors.New("interrupted open returned a cursor or no error")
		}
		return nil
	})
	select {
	case <-begin:
	case <-time.After(fakeGuard):
		interrupt()
		t.Fatal("opening cursor never reached authentication")
	}
	e.access.use(nil)
	open(a.Principal, a.Credential, errors.TypeResourceExhausted)
	interrupt()
	close(leave)
	if err := workers.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	open(a.Principal, b.Credential, errors.TypeUnauthorized)
	first := open(a.Principal, a.Credential, 0)
	if page, err := first.Fetch(ctx, a.Credential, 0); err != nil || !page.GetEof() {
		t.Fatalf("first cursor EOF: %v, %v", page, err)
	}
	open(a.Principal, a.Credential, errors.TypeResourceExhausted)
	second := open(b.Principal, b.Credential, 0)
	open(d.Principal, d.Credential, errors.TypeResourceExhausted)
	started, stopped, finish := make(chan struct{}), make(chan struct{}), make(chan struct{})
	e.access.use(flatHeldAuth{AccessChecker: &rcAccess{policy: e.access.policy}, started: started, stopped: stopped, finish: finish})
	g := context.Pool(ctx).Default().Group()
	g.Go(ctx, func(call context.Context) error {
		page, err := first.Fetch(call, a.Credential, 0)
		if err == nil || page != nil {
			return errors.New("held replay escaped cancellation")
		}
		return nil
	})
	select {
	case <-started:
	case <-time.After(fakeGuard):
		t.Fatal("replay did not reach authentication")
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	copyFirst := *first
	if err := copyFirst.Close(ended); err == nil {
		t.Error("close returned success with a held fetch")
	}
	select {
	case <-stopped:
	case <-time.After(fakeGuard):
		t.Error("close did not cancel replay admission")
	}
	e.access.use(nil)
	open(d.Principal, d.Credential, errors.TypeResourceExhausted)
	close(finish)
	if err := g.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := copyFirst.Close(ended); err == nil {
		t.Fatal("canceled registration release succeeded")
	}
	open(d.Principal, d.Credential, errors.TypeResourceExhausted)
	if err := first.Close(ctx); err != nil {
		t.Fatal(err)
	}
	replacement := open(a.Principal, a.Credential, 0)
	if err := copyFirst.Close(ctx); err != nil {
		t.Fatal(err)
	}
	open(d.Principal, d.Credential, errors.TypeResourceExhausted)
	if err := errors.Join(replacement.Close(ctx), second.Close(ctx)); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatalf("capacity schedule left %d live registrations", live)
	}
}

// TestProtectedFlatHandles checks issuer and principal isolation, independent fetch authentication,
// idempotent close, reaping abandoned and detached cursors, and slot reuse without disturbing a replacement.
// It follows an explicitly run periodic reaper through a registry write refusal, restart and issuer shutdown.
func TestProtectedFlatHandles(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	_, head := flatRoots(t, e, false)
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, head))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	a, b := e.cursor(3, head.TableID), e.cursor(3, head.TableID)
	ctx := auth.WithPrincipal(t.Context(), a.Principal)
	foreign := auth.WithPrincipal(t.Context(), b.Principal)
	s, err := p.s.At(ctx, a.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	tab, ok := s.GetTables().Get(model.NewTableName(head.Namespace, head.Table))
	if !ok {
		t.Fatal("missing selected table")
	}
	args := query.FlatPageArgs{Tables: flatReadManager(t, e), Store: p.s, Rows: 1, Bytes: 1024, Read: tableio.MetadataRead{
		Table: tab, Snapshot: a.Snapshot, Deadline: a.Deadline, CloseTimeout: time.Second, Credential: a.Credential}}
	pool, err := query.NewFlatPagePool(ctx, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	alias := *pool
	restarted, err := query.NewFlatPagePool(ctx, 1, 1)
	if err != nil {
		t.Fatal(err)
	}
	opening, err := pool.IssueWithMetadata(ctx, args)
	h := opening.Handle
	if err != nil || h == "" || opening.Snapshot != a.Snapshot || opening.Rows != args.Rows || opening.Bytes != args.Bytes {
		t.Fatalf("incomplete flat opening: %v", err)
	}
	regs := ggRegistry(t, e).GetRegistrations()
	if len(regs) != 1 || opening.RegistrationExpiry.IsZero() || !opening.RegistrationExpiry.Equal(regs[0].GetExpiresAt().AsTime()) {
		t.Fatal("opening did not return the registration's actual stored expiry")
	}
	columns := opening.Schema.Wire().GetColumns()
	if len(columns) != 1 || columns[0].GetLabel() != "id" {
		t.Fatal("opening metadata did not describe the selected native table", columns)
	}
	columns[0].Label = "caller mutation"
	tampered := []byte(h)
	tampered[0] = '1'
	if tampered[0] == h[0] {
		tampered[0] = '0'
	}
	tests := []struct {
		name string
		pool *query.FlatPagePool
		ctx  context.Context
		h    string
	}{
		{"Error: foreign principal", pool, foreign, h},
		{"Error: fresh issuer", restarted, ctx, h},
		{"Error: altered serial", pool, ctx, string(tampered)},
		{"Error: truncated handle", pool, ctx, h[1:]},
	}
	for _, test := range tests {
		if got, err := test.pool.Fetch(test.ctx, a.Credential, test.h, 0); got != nil || fakeTypeOf(err) != errors.TypeCursorLost {
			t.Fatalf("%s fetch: %v, %v", test.name, got, err)
		}
		if err := test.pool.CloseHandle(test.ctx, test.h); fakeTypeOf(err) != errors.TypeCursorLost {
			t.Fatalf("%s close: %v", test.name, err)
		}
	}
	if v, err := pool.Fetch(ctx, b.Credential, h, 0); v != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatalf("wrong fetch credential: %v, %v", v, err)
	}
	if v, err := alias.Fetch(ctx, a.Credential, h, 0); err != nil || !v.GetEof() || len(v.Batch.GetRows()) != 1 ||
		!proto.Equal(v.Batch.GetSchema(), opening.Schema.Wire()) || v.Batch.Schema.Columns[0].Label != "id" {
		t.Fatalf("owner fetch: %v, %v", v, err)
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := pool.CloseHandle(ended, h); err == nil {
		t.Fatal("failed release became success")
	}
	if v, err := alias.IssueWithMetadata(ctx, args); v != (query.FlatOpening{}) || fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatalf("failed release refunded place: %v", err)
	}
	if err := alias.Reap(t.Context()); err != nil {
		t.Fatal(err)
	}
	next, err := pool.Issue(ctx, args)
	if err != nil || next == h {
		t.Fatalf("replacement handle: %v", err)
	}
	if err := pool.CloseHandle(ctx, h); err != nil {
		t.Fatal(err)
	}
	if err := pool.Reap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if v, err := pool.Fetch(ctx, a.Credential, h, 0); v != nil || fakeTypeOf(err) != errors.TypeCursorExpired {
		t.Fatalf("retired handle fetched: %v, %v", v, err)
	}
	if v, err := pool.Fetch(ctx, a.Credential, next, 0); err != nil || !v.GetEof() {
		t.Fatalf("old close affected replacement: %v", err)
	}
	if err := pool.CloseHandle(ctx, next); err != nil {
		t.Fatal(err)
	}
	args.Idle = time.Millisecond
	idle, err := pool.Issue(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	<-time.After(args.Idle)
	mark := len(e.access.calls())
	if v, err := pool.Fetch(ctx, a.Credential, idle, 0); v != nil || fakeTypeOf(err) != errors.TypeCursorExpired {
		t.Fatalf("idle handle delivered a page or wrong refusal: %v", err)
	}
	if len(e.access.calls()) != mark {
		t.Fatal("idle handle reached catalog admission")
	}
	if _, live := ptRegistrations(t, e); live != 1 {
		t.Fatalf("idle expiry lost cleanup ownership: %d live registrations", live)
	}
	if err := pool.Reap(t.Context()); err != nil {
		t.Fatal(err)
	}
	abandoned, err := alias.Issue(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	<-time.After(args.Idle)
	if err := pool.Reap(t.Context()); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatalf("unfetched expired cursor still registered after reaping: %d", live)
	}
	if v, err := pool.Fetch(ctx, a.Credential, abandoned, 0); v != nil || fakeTypeOf(err) != errors.TypeCursorExpired {
		t.Fatalf("reaped handle not retired: %v", err)
	}
	args.Idle, args.Lifetime = 0, time.Nanosecond
	if token, err := pool.Issue(ctx, args); token != "" || fakeTypeOf(err) != errors.TypeCursorExpired {
		t.Fatalf("expired opening materialization: %v", err)
	}
	args.Lifetime = 3 * time.Second
	hard, err := pool.Issue(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := pool.Fetch(ctx, a.Credential, hard, 0); err != nil || !v.GetEof() {
		t.Fatalf("fetch before lifetime limit: %v", err)
	}
	gate := flatHeldAuth{AccessChecker: &rcAccess{policy: e.access.policy}, started: make(chan struct{}),
		stopped: make(chan struct{}), finish: make(chan struct{})}
	close(gate.finish)
	e.access.use(gate)
	v, replayErr := pool.Fetch(ctx, a.Credential, hard, 0)
	e.access.use(nil)
	if v != nil || fakeTypeOf(replayErr) != errors.TypeCursorExpired {
		t.Fatalf("expiry during replay authentication: %v", replayErr)
	}
	select {
	case <-gate.stopped:
	default:
		t.Fatal("active replay did not observe the lifetime deadline")
	}
	// Hold the immediate pass at the actual registry write. A copy cannot start a second loop.
	match := e.fb.on(fakePut, crRegistry)
	first := e.fb.arm(fakeFault{Match: match, Stall: true})
	worker, stop := context.WithTimeout(t.Context(), fakeGuard)
	defer stop()
	run := func(period time.Duration) func() error {
		g := context.Pool(worker).Default().Group()
		var outcome error
		g.Go(worker, func(call context.Context) error {
			outcome = pool.RunReaper(call, period)
			return nil
		})
		return func() error {
			if err := g.Wait(worker); err != nil {
				t.Fatal(err)
			}
			return outcome
		}
	}
	running := run(time.Millisecond)
	first.Stalled()
	if err := alias.RunReaper(worker, time.Hour); fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatal("duplicate periodic reaper was not refused", err)
	}
	first.Send()
	if err := pool.CloseHandle(ctx, hard); err != nil {
		t.Fatal(err)
	}
	// Arm before Issue so scheduler timing cannot determine whether the failure hits admission or cleanup.
	// A registration or renewal has a live entry; saveRegistry omits the entry on close.
	refusal := e.fb.arm(fakeFault{Stall: true, Unsent: fakeNoToken, Match: func(req fakeRequest) bool {
		var record storage.LifetimesRecord
		return match(req) && len(req.body) > 0 && proto.Unmarshal(req.body, &record) == nil && len(record.GetRegistrations()) == 0
	}})
	args.Idle, args.Lifetime = time.Millisecond, 0
	last, err := pool.Issue(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	// The first inventory could not include last. A later pass must notice expiry without a client fetch or close.
	refusal.Stalled()
	refusal.Send()
	if err := running(); err == nil || worker.Err() != nil {
		t.Fatalf("periodic registry refusal was lost: %v (worker: %v)", err, worker.Err())
	}
	if _, live := ptRegistrations(t, e); live != 1 {
		t.Fatalf("refused periodic release left %d registrations", live)
	}
	if h, err := pool.Issue(ctx, args); h != "" || fakeTypeOf(err) != errors.TypeResourceExhausted {
		t.Fatalf("refused periodic release refunded reservation: %v", err)
	}
	retry := e.fb.arm(fakeFault{Match: match, Stall: true})
	running = run(time.Hour)
	retry.Stalled()
	retry.Send()
	if err := alias.CloseHandle(ctx, last); err != nil {
		t.Fatal(err)
	}
	if err := alias.CloseIssuer(ctx); err != nil {
		t.Fatal(err)
	}
	if err := running(); !errors.Is(err, context.Canceled) || worker.Err() != nil {
		t.Fatalf("issuer did not stop its periodic worker: %v (worker: %v)", err, worker.Err())
	}
	if err := pool.RunReaper(ctx, time.Hour); fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatal("closed issuer accepted periodic cleanup", err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatalf("closed handles left %d registrations", live)
	}
}

// TestProtectedFlatShutdown shuts down across a held issuance and fetch, retaining release ownership after an
// interrupted drain. A lost opening response needs no handle to clean up; a caller-owned direct open survives.
func TestProtectedFlatShutdown(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	_, head := flatRoots(t, e, false)
	ptr := e.publish(e.fb.clock.Now(), ggTable(e, head))
	e.fb.seed(ptr.Rel, ptr.Raw)
	p := attachTableResolver(t, e)
	a := e.cursor(3, head.TableID)
	ctx := auth.WithPrincipal(t.Context(), a.Principal)
	s, err := p.s.At(ctx, a.Snapshot)
	if err != nil {
		t.Fatal(err)
	}
	tab, ok := s.GetTables().Get(model.NewTableName(head.Namespace, head.Table))
	if !ok {
		t.Fatal("missing selected table")
	}
	args := query.FlatPageArgs{Tables: flatReadManager(t, e), Store: p.s, Rows: 1, Bytes: 1024, Read: tableio.MetadataRead{
		Table: tab, Snapshot: a.Snapshot, Deadline: a.Deadline, CloseTimeout: time.Second, Credential: a.Credential}}
	pool, err := query.NewFlatPagePool(ctx, 4, 4)
	if err != nil {
		t.Fatal(err)
	}
	direct, err := pool.Open(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	h, err := pool.Issue(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Issue(ctx, args); err != nil {
		t.Fatal(err)
	}
	wait := func(ch <-chan struct{}) {
		t.Helper()
		select {
		case <-ch:
		case <-time.After(fakeGuard):
			t.Fatal("held admission did not reach its barrier")
		}
	}
	g := context.Pool(ctx).Default().Group()
	hold := func(f func(context.Context) error) flatHeldAuth {
		t.Helper()
		gate := flatHeldAuth{AccessChecker: &rcAccess{policy: e.access.policy}, started: make(chan struct{}),
			stopped: make(chan struct{}), finish: make(chan struct{})}
		e.access.use(gate)
		g.Go(ctx, f)
		wait(gate.started)
		return gate
	}
	read := hold(func(call context.Context) error {
		if v, err := pool.Fetch(call, a.Credential, h, 0); v != nil || err == nil {
			return errors.New("shutdown delivered a held page")
		}
		return nil
	})
	open := hold(func(call context.Context) error {
		if v, err := pool.Issue(call, args); v != "" || err == nil {
			return errors.New("shutdown delivered a held handle")
		}
		return nil
	})
	e.access.use(nil)
	alias := *pool
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if err := alias.CloseIssuer(ended); !errors.Is(err, context.Canceled) {
		t.Fatalf("interrupted drain: %v", err)
	}
	wait(read.stopped)
	wait(open.stopped)
	if v, err := pool.Issue(ctx, args); v != "" || fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatalf("new issue during drain: %v", err)
	}
	if v, err := pool.Fetch(ctx, a.Credential, h, 0); v != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
		t.Fatalf("new fetch during drain: %v", err)
	}
	close(open.finish)
	close(read.finish)
	if err := g.Wait(ctx); err != nil {
		t.Fatal(err)
	}
	if err := pool.CloseIssuer(ended); err == nil {
		t.Fatal("refused release hidden by issuer shutdown")
	}
	if _, live := ptRegistrations(t, e); live != 3 {
		t.Fatalf("failed drain left %d registrations, want 3", live)
	}
	if err := alias.CloseIssuer(ctx); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 1 {
		t.Fatalf("issuer drain left %d registrations, want only direct open", live)
	}
	if err := pool.CloseHandle(ctx, h); err != nil {
		t.Fatal(err)
	}
	if v, err := direct.Fetch(ctx, a.Credential, 0); err != nil || !v.GetEof() {
		t.Fatalf("drain stopped caller-owned cursor: %v", err)
	}
	if err := errors.Join(direct.Close(ctx), pool.CloseIssuer(ctx)); err != nil {
		t.Fatal(err)
	}
}

// flatHeldAuth holds one opening or replay admission through cancellation and the fixture's release.
type flatHeldAuth struct {
	catalog.AccessChecker
	started, stopped, finish chan struct{}
}

// Authenticate signals arrival and cancellation without ever returning a principal.
func (a flatHeldAuth) Authenticate(ctx context.Context, _ auth.Credential) (model.Principal, error) {
	close(a.started)
	select {
	case <-ctx.Done():
		close(a.stopped)
	case <-time.After(fakeGuard):
		return model.Principal{}, errors.New("held admission not canceled")
	}
	select {
	case <-a.finish:
		return model.Principal{}, ctx.Err()
	case <-time.After(fakeGuard):
		return model.Principal{}, errors.New("fixture did not finish held admission")
	}
}
