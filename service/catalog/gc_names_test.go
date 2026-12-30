package catalog

import (
	"fmt"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
)

// metadataFixture holds one metadata-only closure per benchmark table.
type metadataFixture map[model.TableID]immutable.Slice[ClosureObject]

// Resolve returns the selected fixture's metadata, refusing an unknown ID or a non-singleton selection.
func (m metadataFixture) Resolve(ctx context.Context, a ClosureArgs) (immutable.Slice[ClosureObject], error) {
	if a.Tables.Len() == 1 {
		if objects, ok := m[a.Tables.Get(0)]; ok {
			return objects, nil
		}
	}
	return immutable.Slice[ClosureObject]{}, errors.ErrInvalidArgument(ctx, errors.New("expected one fixture table"))
}

// TestTableIndexSelection checks that overlapping read and write sets resolve each existing table at its
// first position and that an ID absent from this snapshot cannot be selected from a different one.
func TestTableIndexSelection(t *testing.T) {
	t.Parallel()
	a, b, absent := model.TableID{1}, model.TableID{2}, model.TableID{3}
	first := model.NewTableName("s", "first")
	second := model.NewTableName("s", "second")
	snap := (&model.CatalogSnapshot{Tables: map[model.TableName]model.ImTable{
		first: (&model.Table{Name: first, ID: a}).Immutable(), second: (&model.Table{Name: second, ID: b}).Immutable(),
	}}).Immutable()
	tables := tablesByID(snap).take(immutable.NewSlice([]model.TableID{b, absent, b}), immutable.NewSlice([]model.TableID{a, b}))
	if len(tables) != 2 || tables[0].GetName() != second || tables[1].GetName() != first || snap.GetTables().Len() != 2 {
		t.Fatal("closure selection lost order, repeated a table, or changed the snapshot")
	}
}

// BenchmarkSnapshotTableClosures compares resolving tables from GC's snapshot iteration against looking
// each record up by ID first. Both paths validate every metadata closure; neither performs Blob I/O.
func BenchmarkSnapshotTableClosures(b *testing.B) {
	var s Store
	s.layout = newLayout(Scope{Container: "warehouse", Prefix: "fixture"})
	fixture := metadataFixture{}
	s.args.Dependencies.Closure = fixture
	source := model.CatalogSnapshot{Tables: map[model.TableName]model.ImTable{}}
	for i := range 256 {
		name := model.NewTableName("s", fmt.Sprintf("t%d", i))
		id := model.TableID{1, byte(i)}
		ref := model.ObjectRef{Location: s.layout.location("tables/s/" + name.Name() + "/metadata")}
		source.Tables[name] = (&model.Table{Name: name, ID: id, Metadata: ref}).Immutable()
		fixture[id] = immutable.NewSlice([]ClosureObject{{Ref: ref, Role: RoleIcebergMetadata}})
	}
	snap := source.Immutable()
	for _, mode := range []string{"lookup", "selected"} {
		b.Run(mode, func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				for _, table := range snap.GetTables().All() {
					var c closure
					var err error
					if mode == "lookup" {
						selected := tablesByID(snap).take(immutable.NewSlice([]model.TableID{table.GetID()}))
						c, err = s.resolveTables(b.Context(), snap, nil, selected)
					} else {
						c, err = s.resolveTables(b.Context(), snap, nil, []model.ImTable{table})
					}
					if err != nil || len(c.names) != 1 {
						b.Fatalf("expected one resolved metadata object: %v", err)
					}
				}
			}
		})
	}
}

// TestUniqueObjects checks in-place compaction of shared root objects and refusal of conflicting object sizes.
func TestUniqueObjects(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		size    uint64
		wantErr bool
	}{
		{"Success: identical records from overlapping manifests", 1, false},
		{"Error: same location and digest but different byte length", 2, true},
	}
	for _, test := range tests {
		first := &storage.Object{Location: "a", ByteLength: 1}
		last := &storage.Object{Location: "b"}
		overlap := &storage.Object{Location: "a", ByteLength: test.size}
		scratch := []*storage.Object{last, first, overlap}
		got, err := uniqueObjects(t.Context(), scratch)
		if (err != nil) != test.wantErr || (test.wantErr && got != nil) {
			t.Fatalf("%s: objects=%v, error=%v", test.name, got, err)
		}
		if !test.wantErr && (len(got) != 2 || &got[0] != &scratch[0] || got[0].Location != "a" || got[1] != last || scratch[2] != nil) {
			t.Fatalf("%s: did not compact the sorted inventory in its scratch slice: %v", test.name, scratch)
		}
	}
}

// TestFrozenRootManifest checks that overlapping registrations contribute one sorted reference per snapshot,
// but disagreement about either the digest or sequence prevents sealing any manifest.
func TestFrozenRootManifest(t *testing.T) {
	t.Parallel()
	first := historyRef{id: model.SnapshotID{1}, sequence: 1}
	second := historyRef{id: model.SnapshotID{2}, sequence: 2}
	tests := []struct {
		name    string
		overlap historyRef
		wantErr bool
	}{
		{"Success: repeated snapshot", first, false},
		{"Error: conflicting digest", historyRef{id: first.id, sequence: first.sequence, digest: model.Digest{1}}, true},
		{"Error: conflicting sequence", historyRef{id: first.id, sequence: 2}, true},
	}
	for _, test := range tests {
		fz := freezer{snapshots: map[historyRef]frozen{}}
		roots := frozenRoots{}
		for _, r := range []historyRef{second, first, test.overlap} {
			roots[r] = struct{}{}
			fz.snapshots[r] = frozen{ref: &storage.SnapshotRef{SnapshotId: r.id.String(), Sequence: r.sequence, Sha256: digestText(r.digest)}}
		}
		got, err := fz.manifest(t.Context(), roots)
		if (err != nil) != test.wantErr || (test.wantErr && got != nil) {
			t.Fatalf("%s: manifest=%v, error=%v", test.name, got, err)
		}
		if !test.wantErr && (len(got) != 2 || got[0] != fz.snapshots[first].ref || got[1] != fz.snapshots[second].ref) {
			t.Fatalf("%s: unexpected sorted manifest %v", test.name, got)
		}
	}
}

// TestFrozenNames checks shared table states, explicit names, and refusal to hand off any inventory on cancellation.
func TestFrozenNames(t *testing.T) {
	t.Parallel()
	a, b := closureState{id: model.TableID{1}}, closureState{id: model.TableID{2}}
	r, s := historyRef{sequence: 1}, historyRef{sequence: 2}
	fz := freezer{
		tables:    map[closureState][]string{a: {"a", "m"}, b: {"b", "m"}},
		snapshots: map[historyRef]frozen{r: {tables: []closureState{a}}, s: {tables: []closureState{a, b}}},
	}
	for _, test := range []struct {
		name        string
		roots       frozenRoots
		extra, want []string
		ctx         context.Context
		wantErr     bool
	}{
		{"Success: only one protected closure", frozenRoots{r: {}}, nil, []string{"a", "m"}, t.Context(), false},
		{"Success: overlapping roots and explicit names", frozenRoots{r: {}, s: {}}, []string{"z", "a"}, []string{"a", "b", "m", "z"}, t.Context(), false},
		{"Success: explicit names only", frozenRoots{}, []string{"z", "a", "z"}, []string{"a", "z"}, t.Context(), false},
		{"Error: canceled before collecting names", frozenRoots{r: {}}, nil, nil, canceled(t), true},
		{"Error: cancellation before lending the only closure", frozenRoots{r: {}}, nil, nil, newCancelOnSecondCheck(t), true},
		{"Error: cancellation before merging closures", frozenRoots{r: {}, s: {}}, []string{"z"}, nil, newCancelOnSecondCheck(t), true},
	} {
		extra := slices.Clone(test.extra)
		got, err := fz.names(test.ctx, test.roots, test.extra)
		if (err != nil) != test.wantErr || (test.wantErr && got != nil) || !slices.Equal(got, test.want) {
			t.Fatalf("%s: got %q, %v; want %q, wantErr=%t", test.name, got, err, test.want, test.wantErr)
		}
		if !slices.Equal(extra, test.extra) || !slices.Equal(fz.tables[a], []string{"a", "m"}) || !slices.Equal(fz.tables[b], []string{"b", "m"}) {
			t.Fatalf("%s: collecting protected names changed an input", test.name)
		}
	}
}

// BenchmarkFrozenNames measures collecting names shared by two snapshots of the same table state, without Blob I/O.
func BenchmarkFrozenNames(b *testing.B) {
	state := closureState{id: model.TableID{1}}
	names := make([]string, 16384)
	for i := range names {
		names[i] = fmt.Sprintf("tables/s/t/data/%05d", i)
	}
	r, s := historyRef{sequence: 1}, historyRef{sequence: 2}
	fz := freezer{tables: map[closureState][]string{state: names}, snapshots: map[historyRef]frozen{
		r: {tables: []closureState{state}}, s: {tables: []closureState{state}},
	}}
	roots := frozenRoots{r: {}, s: {}}
	b.ReportAllocs()
	for b.Loop() {
		if got, err := fz.names(b.Context(), roots, nil); err != nil || len(got) != len(names) {
			b.Fatal("incomplete name inventory", err)
		}
	}
}

// TestBuried compares exact-name and directory-prefix lookup against a direct scan, including skewed sets whose
// common range omits several leading or trailing names.
func TestBuried(t *testing.T) {
	t.Parallel()
	keys := []string{"a", "a/f", "a0", "b", "c", "d", "e", "f"}
	subset := func(mask int) []string {
		var out []string
		for i, k := range keys {
			if mask&(1<<i) != 0 {
				out = append(out, k)
			}
		}
		return out
	}
	for x := range 1 << len(keys) {
		tombs := subset(x)
		sets := []immutable.Slice[string]{immutable.NewSlice(tombs)}
		for y := range 1 << len(keys) {
			names := subset(y)
			want := ""
			for _, name := range names {
				if slices.Contains(tombs, name) {
					want = name
					break
				}
			}
			if want == "" && slices.Contains(tombs, "a/f") {
				want = "a/f"
			}
			if got := buried(sets, names, []string{"a/"}); got != want {
				t.Fatalf("tombstones %q, names %q: got %q, want %q", tombs, names, got, want)
			}
		}
	}
}

// BenchmarkBuriedSparse measures a closure checked against a few tombstones, only the last of which intersects.
func BenchmarkBuriedSparse(b *testing.B) {
	names := make([]string, 16384)
	for i := range names {
		names[i] = fmt.Sprintf("objects/%05d", i)
	}
	sets := []immutable.Slice[string]{immutable.NewSlice([]string{"a", "b", "c", names[len(names)-1]})}
	b.ReportAllocs()
	for b.Loop() {
		if got := buried(sets, names, nil); got != names[len(names)-1] {
			b.Fatal("missing tombstone", got)
		}
	}
}

// BenchmarkBuriedEdgeOverlap checks uneven inventories where only the final two small-side names are in range
// and only the last matches. Either the closure or the tombstone set can be the smaller inventory.
func BenchmarkBuriedEdgeOverlap(b *testing.B) {
	small, large := make([]string, 1024), make([]string, 16384)
	for i := range small {
		small[i] = fmt.Sprintf("objects/%05d", 2*i)
	}
	for i := range large {
		large[i] = fmt.Sprintf("objects/%05d", 2*(len(small)-2)-1+i*3)
	}
	for _, test := range []struct {
		name         string
		tombs, names []string
	}{
		{"small-tombstones", small, large},
		{"small-closure", large, small},
	} {
		b.Run(test.name, func(b *testing.B) {
			sets := []immutable.Slice[string]{immutable.NewSlice(test.tombs)}
			b.ReportAllocs()
			for b.Loop() {
				if got := buried(sets, test.names, nil); got != small[len(small)-1] {
					b.Fatalf("wrong first tombstone: %q", got)
				}
			}
		})
	}
}

// BenchmarkBuriedInterleaved checks two inventories in the same directory with no match until their final name.
func BenchmarkBuriedInterleaved(b *testing.B) {
	names, tombs := make([]string, 4096), make([]string, 4096)
	for i := range names {
		names[i] = fmt.Sprintf("tables/a/data/%05d", 2*i)
		tombs[i] = fmt.Sprintf("tables/a/data/%05d", 2*i+1)
	}
	last := len(names) - 1
	tombs[last] = names[last]
	sets := []immutable.Slice[string]{immutable.NewSlice(tombs)}
	b.ReportAllocs()
	for b.Loop() {
		if got := buried(sets, names, nil); got != names[last] {
			b.Fatal("missing final tombstone", got)
		}
	}
}

// BenchmarkBuriedSeparateTables checks a current table's closure against a different table's tombstones.
func BenchmarkBuriedSeparateTables(b *testing.B) {
	names, tombs := make([]string, 4096), make([]string, 4096)
	for i := range names {
		names[i] = fmt.Sprintf("tables/a/data/%05d", i)
		tombs[i] = fmt.Sprintf("tables/b/data/%05d", i)
	}
	sets := []immutable.Slice[string]{immutable.NewSlice(tombs)}
	b.ReportAllocs()
	for b.Loop() {
		if got := buried(sets, names, nil); got != "" {
			b.Fatal("unexpected tombstone", got)
		}
	}
}

// TestDirectoryCover compares GC's lookup with literal coverage across every subset of two nested directory
// families and a similarly named sibling. Building the lookup must preserve the evidence for the roots manifest.
func TestDirectoryCover(t *testing.T) {
	t.Parallel()
	dirs := []string{"a/", "a//", "a/b/", "a/b/c/", "aa/", "z/", "z/b/"}
	names := []string{"0", "a", "a-/file", "a//file", "a/b/c/file", "a/d", "aa", "aa/file", "z/a", "z/z", "zz/file"}
	for mask := range 1 << len(dirs) {
		var prefixes []string
		for i, dir := range dirs {
			if mask&(1<<i) != 0 {
				prefixes = append(prefixes, dir)
			}
		}
		evidence := slices.Clone(prefixes)
		cover := outerDirectories(prefixes)
		if !slices.Equal(prefixes, evidence) {
			t.Fatalf("freeze evidence changed: got %q, want %q", prefixes, evidence)
		}
		for _, name := range slices.Concat(names, dirs) {
			want := slices.ContainsFunc(evidence, func(p string) bool { return strings.HasPrefix(name, p) })
			if got := cover.contains(name); got != want {
				t.Fatalf("coverage of %q under %q: got %t, want %t", name, evidence, got, want)
			}
		}
	}
}

// BenchmarkDirectoryCover measures building and querying a protection index, including construction alone when
// one parent covers the entire suffix. It performs no Blob or seal I/O.
func BenchmarkDirectoryCover(b *testing.B) {
	var dirs, names []string
	for i := range 1024 {
		dir := fmt.Sprintf("tables/ns/table-%04d/attempts/", i)
		dirs = append(dirs, dir, dir+"aaa/")
		names = append(names, dir+"bbb/data/file", dir[:len(dir)-1]+"-old/file")
	}
	b.Run("linear", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			hits := 0
			for _, name := range names {
				if slices.ContainsFunc(dirs, func(p string) bool { return strings.HasPrefix(name, p) }) {
					hits++
				}
			}
			if hits != len(names)/2 {
				b.Fatal(hits)
			}
		}
	})
	b.Run("indexed", func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			cover := outerDirectories(dirs)
			hits := 0
			for _, name := range names {
				if cover.contains(name) {
					hits++
				}
			}
			if hits != len(names)/2 {
				b.Fatal(hits)
			}
		}
	})
	b.Run("one-parent", func(b *testing.B) {
		prefixes := append([]string{"tables/"}, dirs...)
		b.ReportAllocs()
		for b.Loop() {
			if cover := outerDirectories(prefixes); len(cover) != 1 || cover[0] != "tables/" {
				b.Fatal("descendants changed parent coverage")
			}
		}
	})
}

// TestResultOf checks exact GC result names, including the last representable attempt and nearby control names.
func TestResultOf(t *testing.T) {
	t.Parallel()
	tx := model.TransactionID(strings.Repeat("ab", 32))
	base := transactionDir(tx) + "attempts/"
	const last = ^model.AttemptID(0)
	tests := []struct {
		name string
		path string
		want model.AttemptID
	}{
		{"Success: first attempt", resultName(tx, 1), 1},
		{"Success: last attempt", resultName(tx, last), last},
		{"Error: overflow", base + "18446744073709551616/result.pb", 0},
		{"Error: leading zero", base + "01/result.pb", 0},
		{"Error: signed attempt", base + "+1/result.pb", 0},
		{"Error: zero attempt", base + "0/result.pb", 0},
		{"Error: result nested under another attempt", base + "1/attempts/2/result.pb", 0},
		{"Error: result name prefix", resultName(tx, 1) + ".save", 0},
		{"Error: upload intent", base + "1/uploads/result.pb", 0},
		{"Error: noncanonical transaction", resultName(model.TransactionID(strings.ToUpper(string(tx))), 1), 0},
	}

	for _, test := range tests {
		id, n, ok := resultOf(test.path)
		if ok != (test.want != 0) || n != test.want || ok && id != tx || !ok && id != "" {
			t.Errorf("%s: got (%q, %d, %t)", test.name, id, n, ok)
		}
	}
}

// TestManagedRole distinguishes exact output roles from lookalikes with extra, missing or empty components.
func TestManagedRole(t *testing.T) {
	t.Parallel()
	dir := "tables/ns/t/attempts/" + strings.Repeat("ab", 32) + "/1/"
	tests := []struct {
		name, path string
		role       storage.ObjectRole
	}{
		{"Success: data file", "data/file.parquet", storage.ObjectRole_OBJECT_ROLE_DATA},
		{"Success: metadata file", "metadata/v1.metadata.json", storage.ObjectRole_OBJECT_ROLE_ICEBERG_METADATA},
		{"Success: manifest list", "metadata/snap-1.avro", storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST_LIST},
		{"Success: manifest", "metadata/m1.avro", storage.ObjectRole_OBJECT_ROLE_ICEBERG_MANIFEST},
		{"Success: index run", "indexes/ix/run.sst", storage.ObjectRole_OBJECT_ROLE_INDEX_RUN},
		{"Success: index manifest", "indexes/ix/manifest.pb", storage.ObjectRole_OBJECT_ROLE_INDEX_MANIFEST},
		{"Error: nested index run", "indexes/ix/sub/run.sst", 0},
		{"Error: empty index name", "indexes//run.sst", 0},
		{"Error: missing index name", "indexes/run.sst", 0},
		{"Error: nested data file", "data/sub/file.parquet", 0},
		{"Error: file without stem", "data/.parquet", 0},
		{"Error: trailing slash", "indexes/ix/run.sst/", 0},
	}
	for _, test := range tests {
		if got, ok := managedRole(dir + test.path); ok != (test.role != 0) || got != test.role {
			t.Errorf("%s: got (%v, %t), want role %v", test.name, got, ok, test.role)
		}
	}
}

// BenchmarkManagedRole measures recognition of data, index and over-depth names without listing or fencing.
func BenchmarkManagedRole(b *testing.B) {
	dir := "tables/ns/t/attempts/" + strings.Repeat("ab", 32) + "/1/"
	names := []string{dir + "data/file.parquet", dir + "indexes/ix/run.sst", dir + strings.Repeat("sub/", 64) + "run.sst"}
	b.ReportAllocs()
	for b.Loop() {
		for _, name := range names {
			managedRole(name)
		}
	}
}

// BenchmarkResultOf measures name recognition alone for an inventory containing one result and two control records.
func BenchmarkResultOf(b *testing.B) {
	tx := model.TransactionID(strings.Repeat("ab", 32))
	names := []string{resultName(tx, 123), inventoryName(tx, 123), validationName(tx, 123)}
	b.ReportAllocs()
	for b.Loop() {
		for _, name := range names {
			resultOf(name)
		}
	}
}
