//go:build iceflow_iceberg_interop

package tableio

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"

	iceberg "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// manifestOracle carries the independent writer's two metadata roots and scans of their snapshots.
type manifestOracle struct {
	Metadata    string
	OldMetadata string `json:"old_metadata"`
	UUID        string
	Snapshots   []struct {
		ID        int64
		List      string
		Manifests []string
		Data      []string
	}
}

// TestLongIdentityScan compares complete scans of two identity partitions and their successor after deletion.
// The combined manifest lengths must fit before the first opens. Substituting another partition's otherwise
// valid Parquet bytes must return no rows from either partition.
func TestLongIdentityScan(t *testing.T) {
	t.Parallel()
	oracle, load := manifestFixture(t, "")
	id, err := model.ParseTableID(t.Context(), oracle.UUID)
	if err != nil {
		t.Fatal(err)
	}
	checkFileDemand(t, id, oracle.OldMetadata, load)
	head := oracle.Snapshots[1]
	root := load(oracle.Metadata)
	ref := model.ObjectRef{Location: oracle.Metadata, Digest: sha256.Sum256(root), Size: int64(len(root))}
	limit := ref.Size + int64(len(load(head.List)))
	for _, path := range head.Manifests {
		limit += int64(len(load(path)))
	}
	var visited []string
	source := func(_ context.Context, loc string, _ catalog.ObjectRole, _ int64) ([]byte, error) {
		visited = append(visited, loc)
		return load(loc), nil
	}
	rejected, err := planFlatScan(t.Context(), flatSelection{id, ref, source, scanFields}, nil, flatReadBudget{limit - 1, flatLimit})
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || rejected.files != nil ||
		!slices.Equal(visited, []string{oracle.Metadata, head.List}) {
		t.Fatal("one byte short across multiple manifests must refuse before opening the first", visited, err)
	}
	tests := []struct {
		name, root string
		rows       []int64
		swap       bool
	}{
		{"Success: complete scan reads both partitions", oracle.OldMetadata, []int64{1, 2}, false},
		{"Success: successor excludes the removed partition", oracle.Metadata, []int64{2}, false},
		{"Error: valid file from another partition", oracle.OldMetadata, nil, true},
	}
	for _, test := range tests {
		raw := load(test.root)
		ref := model.ObjectRef{Location: test.root, Digest: sha256.Sum256(raw), Size: int64(len(raw))}
		var first []byte
		dataReads := 0
		source := func(_ context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
			b := load(loc)
			if int64(len(b)) > limit {
				t.Fatal("fixture exceeds flat scan limit")
			}
			if role == catalog.RoleData {
				dataReads++
				if first == nil {
					first = b
				} else if test.swap {
					if len(first) != len(b) || bytes.Equal(first, b) {
						t.Fatal("substitution requires different valid files of the same manifest length")
					}
					return first, nil
				}
			}
			return b, nil
		}
		got, err := readFlatSnapshot(t.Context(), flatSelection{id, ref, source, scanFields})
		if test.swap {
			if k := errors.Details(err).GetKind(); k != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA ||
				got.Batch.Wire() != nil || got.Schema.Wire() != nil || dataReads != 2 {
				t.Fatalf("%s: invalid partition accepted or wrong refusal after %d reads: %v", test.name, dataReads, err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		var vals []int64
		for _, r := range got.Batch.Wire().Rows {
			vals = append(vals, r.Values[0].GetInteger())
		}
		slices.Sort(vals)
		if !slices.Equal(vals, test.rows) || dataReads != len(test.rows) {
			t.Fatalf("%s: got %v from %d files", test.name, vals, dataReads)
		}
	}
}

// TestNullableIdentityScan distinguishes explicitly NULL tuples from long zero on independently written files.
// Neither a mismatched physical row nor an absent optional source can confirm a NULL partition.
func TestNullableIdentityScan(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	o, load := manifestFixture(t, "nullable")
	id, err := model.ParseTableID(ctx, o.UUID)
	if err != nil {
		t.Fatal(err)
	}
	source := func(_ context.Context, loc string, _ catalog.ObjectRole, _ int64) ([]byte, error) {
		return load(loc), nil
	}
	root := load(o.OldMetadata)
	input := flatSelection{id, model.ObjectRef{Location: o.OldMetadata, Digest: sha256.Sum256(root)}, source, scanFields}
	plan, err := planFlatScan(ctx, input, nil, flatReadBudget{flatLimit, flatLimit})
	if err != nil || len(plan.files) != 2 {
		t.Fatal("expected NULL and zero partitions", err)
	}
	nulls := 0
	for _, file := range plan.files {
		batch, _, err := plan.readFile(ctx, source, file, flatLimit)
		if err != nil || len(batch.GetRows()) != 1 {
			t.Fatal("partition read", err)
		}
		value := batch.Rows[0].Values[0]
		if file.nullSource != 0 {
			nulls++
			if value.GetNull() == nil {
				t.Fatal("NULL partition produced an integer")
			}
			file.nullSource = 0
		} else {
			if value.GetNull() != nil || value.GetInteger() != 0 {
				t.Fatal("zero partition produced another value")
			}
			file.nullSource = int(plan.layout.schema.Wire().Fields[plan.layout.column].Id)
		}
		if b, _, err := plan.readFile(ctx, source, file, flatLimit); b != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
			t.Fatal("opposite manifest nullness must refuse the file", err)
		}
	}
	if nulls != 1 {
		t.Fatal("expected exactly one NULL partition", nulls)
	}
	missing := plan.layout.schema.Wire()
	missing.Fields[plan.layout.column].Id++
	schema, err := model.FreezeSchema(ctx, missing)
	if err != nil {
		t.Fatal(err)
	}
	plan.layout.schema = schema
	for _, f := range plan.files {
		if f.nullSource != 0 {
			f.nullSource = int(missing.Fields[plan.layout.column].Id)
			if b, _, err := plan.readFile(ctx, source, f, flatLimit); b != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
				t.Fatal("projected missing field cannot attest a NULL tuple", err)
			}
		}
	}
}

// TestTypedIdentityScan reopens PyIceberg Boolean, integer and temporal identity parents, rewriting their NULL and non-NULL
// partitions and checking the native typed addition and tombstones instead of treating every tuple as a long.
func TestTypedIdentityScan(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		mode string
		kind pb.PrimitiveType
		want int64
	}{
		{"azure-int", pb.PrimitiveType_PRIMITIVE_TYPE_INT32, -2147483648},
		{"azure-true", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, 1},
		{"azure-false", pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN, 0},
		{"azure-date", pb.PrimitiveType_PRIMITIVE_TYPE_DATE, -1},
		{"azure-time", pb.PrimitiveType_PRIMITIVE_TYPE_TIME, 86400000000 - 1},
		{"azure-timestamp", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMP, -1},
		{"azure-instant", pb.PrimitiveType_PRIMITIVE_TYPE_TIMESTAMPTZ, -1},
	} {
		checkTypedIdentity(t, test.mode, test.kind, test.want)
	}
}

// captureIdentity reads a PyIceberg fixture's exact earlier or current native metadata and live objects.
func captureIdentity(t *testing.T, mode string, current bool) (FlatCapture, table.Metadata) {
	t.Helper()
	ctx := t.Context()
	o, load := manifestFixture(t, mode)
	id, err := model.ParseTableID(ctx, o.UUID)
	if err != nil {
		t.Fatal(err)
	}
	loc := o.OldMetadata
	if current {
		loc = o.Metadata
	}
	raw := load(loc)
	meta, err := table.ParseMetadataBytes(raw)
	if err != nil {
		t.Fatal(err)
	}
	tb := model.Table{ID: id, Name: model.NewTableName("test", "items"),
		Metadata: model.ObjectRef{Location: loc, Digest: sha256.Sum256(raw), Size: int64(len(raw))}}
	source := func(_ context.Context, loc string, _ catalog.ObjectRole, _ int64) ([]byte, error) {
		return load(loc), nil
	}
	parent, err := captureFlat(ctx, catalog.Scope{Account: "fixture", Container: "warehouse", Prefix: "iceflow"}, tb.Immutable(), source, rewriteFields)
	if err != nil {
		t.Fatal(err)
	}
	return parent, meta
}

// checkTypedIdentity retains only the fixture's single non-NULL partition and reopens the replacement.
func checkTypedIdentity(t *testing.T, mode string, kind pb.PrimitiveType, want int64) {
	t.Helper()
	ctx := t.Context()
	parent, meta := captureIdentity(t, mode, false)
	rows := parent.Rows.Batch.Wire()
	if len(rows.Rows) != 2 || rows.Schema.Columns[0].Type.GetPrimitive() != kind {
		t.Fatal(mode, "unexpected input rows", rows)
	}
	if rows.Rows[0].Values[0].GetNull() != nil {
		rows.Rows[0], rows.Rows[1] = rows.Rows[1], rows.Rows[0]
	}
	cell := rows.Rows[0].Values[0]
	n := cell.GetInteger()
	if kind == pb.PrimitiveType_PRIMITIVE_TYPE_BOOLEAN {
		n = booleanRank(cell.GetBoolean())
	} else if kind != pb.PrimitiveType_PRIMITIVE_TYPE_INT32 {
		n = cell.GetTemporal()
	}
	if rows.Rows[1].Values[0].GetNull() == nil || n != want {
		t.Fatal(mode, "wrong identity values", rows)
	}
	rows.Rows = rows.Rows[:1]
	survivor, err := model.FreezeBatch(ctx, rows)
	if err != nil {
		t.Fatal(err)
	}
	f := stageFixture(t)
	next := int64(1)
	if meta.CurrentSnapshot().SnapshotID == next {
		next++
	}
	child, err := BuildFlatReplacement(ctx, FlatReplacementArgs{Parent: parent.Image, Schema: parent.Rows.Schema, Rows: survivor,
		Attempt: model.NewAttemptKey(model.TransactionID(strings.Repeat("b", 64)), 1), SnapshotID: next, TimestampMS: meta.LastUpdatedMillis() + 1,
		Staging: f.scope, FileBytes: f.bytes})
	if err != nil {
		t.Fatal(err)
	}
	got, err := ReadFlatOverwrite(ctx, parent.Image, child)
	if err != nil || !got.Batch.Wire().EqualVT(survivor.Wire()) {
		t.Fatalf("%s: reopened replacement: %v, %v", mode, got.Batch.Wire(), err)
	}
	checkIdentityReadback(t, parent.Image, child, "check-identity")
}

// TestIdentityCompaction merges two data files at the same identity, including NULL, but never mixes NULL and zero.
func TestIdentityCompaction(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	for _, mode := range []string{"azure-compact-null", "azure-compact-zero", "azure-compact-mixed"} {
		parent, meta := captureIdentity(t, mode, true)
		candidate, err := parent.compactionInputs(ctx, flatLimit)
		if err != nil || (candidate == nil) != (mode == "azure-compact-mixed") {
			t.Fatalf("%s: wrong merge eligibility: %v", mode, err)
		}
		if candidate == nil {
			continue
		}
		stage := stageFixture(t)
		file, err := candidate.Rows.StagePartition(ctx, stage.scope, stage.bytes)
		if err != nil {
			t.Fatal(err)
		}
		next := int64(1)
		for meta.SnapshotByID(next) != nil {
			next++
		}
		args := FlatCompactionArgs{Parent: parent.Image, File: file, Attempt: model.NewAttemptKey(model.TransactionID(strings.Repeat("b", 64)), 1),
			SnapshotID: next, TimestampMS: meta.LastUpdatedMillis() + 1}
		child, err := BuildFlatCompaction(ctx, args)
		if err != nil {
			t.Fatal(mode, err)
		}
		checkIdentityReadback(t, parent.Image, child, "check-identity-merge")
		if args.File.Identity.IsSet() {
			args.File.Identity = args.File.Identity.Unset()
		} else {
			args.File.Identity = args.File.Identity.Set(0)
		}
		if wrong, err := BuildFlatCompaction(ctx, args); err == nil || len(wrong.Objects) != 0 {
			t.Fatal(mode, "substituted staged partition accepted")
		}
		if err := file.File.Close(ctx); err != nil {
			t.Fatal(err)
		}
	}
}

// checkIdentityReadback supplies only the exact parent and child images to an independent native reader.
func checkIdentityReadback(t *testing.T, parent, child FlatImageArgs, mode string) {
	t.Helper()
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	}()
	for _, image := range []FlatImageArgs{parent, child} {
		for _, o := range image.Objects {
			rel, ok := strings.CutPrefix(o.Object.Ref.Location, "az://warehouse/")
			if !ok || !filepath.IsLocal(rel) {
				t.Fatal("unexpected native fixture location", o.Object.Ref.Location)
			}
			if err := root.MkdirAll(filepath.Dir(rel), 0700); err != nil {
				t.Fatal(err)
			}
			if err := root.WriteFile(rel, o.Bytes, 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	cmd := exec.CommandContext(t.Context(), python, "../testing/iceberg/manifest_fixture.py", dir, mode,
		parent.Table.GetMetadata().Location, child.Table.GetMetadata().Location)
	if out, err := cmd.CombinedOutput(); err != nil {
		t.Fatalf("PyIceberg replacement readback: %v: %s", err, out)
	}
}

// checkFileDemand requires planning to cap each known-length object at its own length and open neither partition.
// Each demand reads only its own file. If even the minimum result cannot fit, a materialized scan reads neither
// partition, returns no image and leaves the caller's budget unchanged.
// The second demand uses a different, refusing source: the plan cannot reuse the first caller's access.
func checkFileDemand(t *testing.T, id model.TableID, root string, load func(string) []byte) {
	t.Helper()
	raw := load(root)
	ref := model.ObjectRef{Location: root, Digest: sha256.Sum256(raw), Size: int64(len(raw))}
	var listBytes, firstManifest int64
	metadata := func(_ context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
		if role == catalog.RoleData {
			t.Fatal("data opened while planning")
		}
		b := load(loc)
		if (role == catalog.RoleIcebergMetadata || role == catalog.RoleIcebergManifest) && limit != int64(len(b)) {
			t.Fatalf("known-length object %q received ceiling %d, want %d", loc, limit, len(b))
		}
		if role == catalog.RoleIcebergManifestList {
			listBytes = int64(len(b))
		} else if role == catalog.RoleIcebergManifest && firstManifest == 0 {
			firstManifest = int64(len(b))
		}
		if int64(len(b)) > limit {
			t.Fatal("metadata exceeds budget")
		}
		return b, nil
	}
	plan, err := planFlatScan(t.Context(), flatSelection{id, ref, metadata, scanFields}, nil, flatReadBudget{flatLimit, flatLimit})
	if err != nil || len(plan.files) != 2 {
		t.Fatal("expected both partitions in the inventory", err)
	}
	var visited []catalog.ObjectRole
	tight := func(ctx context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
		visited = append(visited, role)
		return metadata(ctx, loc, role, limit)
	}
	short := flatReadBudget{ref.Size + listBytes + firstManifest - 1, flatLimit}
	rejected, err := planFlatScan(t.Context(), flatSelection{id, ref, tight, scanFields}, nil, short)
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || rejected.files != nil ||
		!slices.Equal(visited, []catalog.ObjectRole{catalog.RoleIcebergMetadata, catalog.RoleIcebergManifestList}) {
		t.Fatal("one byte short of the first declared manifest", visited, err)
	}
	reads := 0
	firstBytes := 0
	refused := errors.New("second file refused")
	for i, f := range plan.files {
		source := func(_ context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
			reads++
			if loc != f.path || role != catalog.RoleData || limit != f.size {
				t.Fatal("file demand exceeded its manifest declaration")
			}
			if i != 0 {
				return nil, refused
			}
			return load(loc), nil
		}
		b, _, err := plan.readFile(t.Context(), source, f, flatLimit)
		if reads != i+1 || i == 0 && (err != nil || len(b.GetRows()) != 1 || b.Rows[0].Values[0].GetInteger() != f.long) ||
			i == 1 && (err != refused || b != nil) {
			t.Fatal("file demand read ahead, lost a partition or reused stale access", reads, err)
		}
		if i == 0 {
			firstBytes = b.SizeVT()
		}
	}
	source := func(ctx context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
		if role != catalog.RoleData {
			return metadata(ctx, loc, role, limit)
		}
		reads++
		return load(loc), nil
	}
	for _, room := range []int{firstBytes, (&pb.Batch{Schema: plan.columns}).SizeVT() + 1} {
		reads = 0
		budget := flatReadBudget{flatLimit, room}
		got, err := scanFlatBudget(t.Context(), flatSelection{id, ref, source, scanFields}, nil, &budget)
		if reads != 0 || got.Batch.Wire() != nil || got.Schema.Wire() != nil ||
			budget != (flatReadBudget{flatLimit, room}) || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Fatal("impossible materialized scan read excess data, charged the budget or returned rows", reads, budget, err)
		}
		for _, ceiling := range []int{1, 2} {
			reads = 0
			budget := flatReadBudget{flatLimit, flatLimit}
			got, err := scanFlatRows(t.Context(), flatSelection{id, ref, source, scanFields}, nil, &budget, ceiling)
			if ceiling == 1 {
				if reads != 0 || got.Batch != (model.Batch{}) || budget != (flatReadBudget{flatLimit, flatLimit}) ||
					errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED || !errors.Details(err).GetPermanent() {
					t.Fatal("cumulative row ceiling did not refuse both files before data reads", reads, budget, err)
				}
			} else if err != nil || got.Batch.NumRows() != 2 || reads != 2 {
				t.Fatal("exact row ceiling lost a file", reads, err)
			}
		}
	}
}

// manifestFixture writes one real table (local, Azure-named, or with an inherited manifest) inside a temporary directory.
func manifestFixture(t *testing.T, mode string) (manifestOracle, func(string) []byte) {
	t.Helper()
	dir := t.TempDir()
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	args := []string{"../testing/iceberg/manifest_fixture.py", dir}
	if mode != "" {
		args = append(args, mode)
	}
	cmd := exec.CommandContext(t.Context(), python, args...)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	b, err := cmd.Output()
	if err != nil {
		t.Fatalf("PyIceberg fixture: %v: %s", err, &stderr)
	}
	var oracle manifestOracle
	if err := json.Unmarshal(b, &oracle); err != nil {
		t.Fatal(err)
	}
	if len(oracle.Snapshots) != 2 || len(oracle.Snapshots[1].Manifests) < 2 {
		t.Fatal("fixture did not produce two snapshot observations and a multi-manifest successor")
	}
	dir, err = filepath.EvalSymlinks(dir)
	if err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := root.Close(); err != nil {
			t.Error(err)
		}
	})
	azure := mode == "azure" || strings.HasPrefix(mode, "azure-")
	load := func(loc string) []byte {
		u, err := url.Parse(loc)
		if err != nil {
			t.Fatalf("unexpected fixture URI %q", loc)
		}
		var rel string
		switch {
		case azure && u.Scheme == "az" && u.Host == "warehouse":
			rel = u.Path[1:]
		case !azure && u.Scheme == "file" && u.Host == "":
			rel, err = filepath.Rel(dir, u.Path)
			if err != nil {
				t.Fatal(err)
			}
		default:
			t.Fatalf("unexpected fixture URI %q", loc)
		}
		b, err := root.ReadFile(rel)
		if err != nil {
			t.Fatal(err)
		}
		return b
	}
	return oracle, load
}

// TestManifestSnapshots compares the private walker to PyIceberg scans of both snapshots of a partitioned table.
// The fixture independently reads the real Parquet rows. Only the list and manifest bytes are lent to the walker.
// A snapshot record count is checked even when the file count is absent.
func TestManifestSnapshots(t *testing.T) {
	t.Parallel()
	oracle, load := manifestFixture(t, "")
	meta, err := table.ParseMetadataBytes(load(oracle.Metadata))
	if err != nil {
		t.Fatal(err)
	}
	old, head := oracle.Snapshots[0], oracle.Snapshots[1]
	last := head.Manifests[len(head.Manifests)-1]
	tests := []struct {
		name    string
		version int
		target  string
		fault   string
		wantErr bool
	}{
		{"Success: current excludes the deleted data file", 1, "", "", false},
		{"Success: historical still includes both data files", 0, "", "", false},
		{"Success: inherited manifest remains readable after its adding snapshot expires", 1, "", "expired", false},
		{"Error: historical list missing", 0, old.List, "missing", true},
		{"Error: manifest record budget exhausted before damaged trailing block", 1, head.List, "limited-tail", true},
		{"Error: with enough slots the damaged trailing block is read", 1, head.List, "damaged-tail", true},
		{"Error: valid list of another snapshot", 1, head.List, "swap", true},
		{"Error: current list incorrectly claims no parent", 1, head.List, "parent", true},
		{"Error: first list incorrectly claims a parent", 0, old.List, "parent", true},
		{"Error: historical list names a manifest from a later sequence", 0, old.List, "future", true},
		{"Error: another snapshot claims the selected positive sequence", 0, old.List, "other-origin", true},
		{"Error: selected snapshot claims an older manifest sequence", 0, old.List, "older-origin-sequence", true},
		{"Error: retained earlier snapshot claims a different sequence", 1, head.List, "older-retained-origin", true},
		{"Error: manifests disagree on an unretained origin's sequence", 1, head.List, "conflicting-origin", true},
		{"Error: unretained origin claims a retained snapshot's positive sequence", 1, head.List, "retained-sequence", true},
		{"Error: distinct expired origins claim one positive sequence", 1, "", "expired-collision", true},
		{"Error: manifest minimum sequence exceeds its own sequence", 0, old.List, "minimum", true},
		{"Error: manifest minimum sequence is negative", 0, old.List, "negative-minimum", true},
		{"Error: in-range minimum differs from every live entry", 0, old.Manifests[0], "absent-minimum", true},
		{"Error: list references an unknown partition spec", 0, old.List, "spec", true},
		{"Error: header-only list omits the snapshot's files", 1, head.List, "empty", true},
		{"Error: later manifest missing", 1, last, "missing", true},
		{"Error: later manifest has corrupt Avro of the declared length", 1, last, "corrupt", true},
		{"Error: list overstates the later manifest's row count", 1, last, "row-count", true},
		{"Error: list declares negative rows in a later manifest", 1, head.List, "negative-rows", true},
		{"Error: list declares rows without any files of their status", 1, head.List, "rows-without-files", true},
		{"Error: snapshot record total includes a deleted row", 1, last, "total-records", true},
		{"Success: record total without optional file total", 1, "", "records-only", false},
		{"Error: wrong record total without optional file total", 1, last, "wrong-records-only", true},
		{"Error: byte total includes a removed data file", 1, last, "total-files-size", true},
		{"Error: data-only scan contradicts reported live delete files", 1, last, "total-delete-files", true},
		{"Error: data-only scan contradicts reported position deletes", 1, last, "total-position-deletes", true},
		{"Error: data-only scan contradicts reported equality deletes", 1, last, "total-equality-deletes", true},
	}
	for _, test := range tests {
		oracle, load, meta := oracle, load, meta
		if test.fault == "expired" || test.fault == "expired-collision" {
			oracle, load = manifestFixture(t, "inherited")
			meta, err = table.ParseMetadataBytes(load(oracle.Metadata))
			if err != nil {
				t.Fatal(err)
			}
			builder, err := table.MetadataBuilderFromBase(meta, oracle.Metadata)
			if err != nil {
				t.Fatal(err)
			}
			if err := builder.RemoveSnapshots([]int64{oracle.Snapshots[0].ID}, false); err != nil {
				t.Fatal(err)
			}
			meta, err = builder.Build()
			if err != nil || meta.SnapshotByID(oracle.Snapshots[0].ID) != nil {
				t.Fatal("expected metadata without the expired adding snapshot", err)
			}
		}
		want := oracle.Snapshots[test.version]
		if test.fault == "expired-collision" {
			test.target = want.List
		}
		reads := []string{}
		read := func(_ context.Context, loc string, _ int64) ([]byte, error) {
			reads = append(reads, loc)
			if loc != want.List && !slices.Contains(want.Manifests, loc) {
				t.Fatalf("%s: unexpected read %q", test.name, loc)
			}
			if loc == want.List && slices.Contains([]string{"row-count", "negative-rows", "rows-without-files", "future", "other-origin",
				"older-origin-sequence", "older-retained-origin", "conflicting-origin", "retained-sequence", "expired-collision", "minimum", "negative-minimum",
				"absent-minimum", "spec"}, test.fault) {
				files, err := iceberg.ReadManifestList(bytes.NewReader(load(loc)))
				if err != nil {
					t.Fatal(err)
				}
				idx := len(files) - 1
				if test.fault != "row-count" && test.fault != "negative-rows" && test.fault != "rows-without-files" {
					idx = 0
				}
				m := files[idx]
				snap := meta.SnapshotByID(want.ID)
				seq, minimum, added, spec := m.SequenceNumber(), m.MinSequenceNumber(), m.AddedRows(), m.PartitionSpecID()
				origin := m.SnapshotID()
				addedFiles := m.AddedDataFiles()
				existing, deleted := m.ExistingRows(), m.DeletedRows()
				switch test.fault {
				case "future":
					seq = snap.SequenceNumber + 1
				case "other-origin":
					origin = head.ID
				case "older-origin-sequence":
					seq, minimum = 0, 0
				case "older-retained-origin":
					origin, seq, minimum = old.ID, 0, 0
				case "retained-sequence":
					origin = 1
					for meta.SnapshotByID(origin) != nil {
						origin++
					}
					seq, minimum = meta.SnapshotByID(old.ID).SequenceNumber, 0
				case "conflicting-origin", "expired-collision":
					origin = 1
					for meta.SnapshotByID(origin) != nil {
						origin++
					}
					seq, minimum = 0, 0
					otherOrigin := origin
					if test.fault == "expired-collision" {
						seq = 1
						otherOrigin++
						for meta.SnapshotByID(otherOrigin) != nil {
							otherOrigin++
						}
					}
					other := files[1]
					files[1] = iceberg.NewManifestBuilder(2, other.FilePath(), other.Length(), other.PartitionSpecID(), otherOrigin).
						SequenceNumber(1, 0).Content(other.ManifestContent()).Partitions(other.Partitions()).
						ExistingFiles(other.ExistingDataFiles()).AddedFiles(other.AddedDataFiles()).DeletedFiles(other.DeletedDataFiles()).
						ExistingRows(other.ExistingRows()).AddedRows(other.AddedRows()).DeletedRows(other.DeletedRows()).Build()
				case "minimum":
					minimum = seq + 1
				case "negative-minimum":
					minimum = -2 // The writer replaces -1 with the inherited sequence.
				case "absent-minimum":
					if minimum <= 0 {
						t.Fatal("fixture requires a positive live minimum")
					}
					minimum--
				case "spec":
					spec++
				case "row-count":
					switch {
					case addedFiles > 0:
						added++
					case m.ExistingDataFiles() > 0:
						existing++
					case m.DeletedDataFiles() > 0:
						deleted++
					default:
						t.Fatal("fixture requires a nonempty manifest")
					}
				case "negative-rows":
					added = -1
				case "rows-without-files":
					addedFiles, added = 0, 1
				}
				files[idx] = iceberg.NewManifestBuilder(2, m.FilePath(), m.Length(), spec, origin).
					SequenceNumber(seq, minimum).Content(m.ManifestContent()).Partitions(m.Partitions()).
					ExistingFiles(m.ExistingDataFiles()).AddedFiles(addedFiles).DeletedFiles(m.DeletedDataFiles()).
					ExistingRows(existing).AddedRows(added).DeletedRows(deleted).Build()
				var buf bytes.Buffer
				if err := iceberg.WriteManifestList(2, &buf, want.ID, snap.ParentSnapshotID, &snap.SequenceNumber, 0, files); err != nil {
					t.Fatal(err)
				}
				return buf.Bytes(), nil
			}
			if loc == test.target {
				switch test.fault {
				case "limited-tail", "damaged-tail":
					// One more OCF record and one byte declared, but no block body or sync marker.
					return append(load(loc), 2, 2), nil
				case "parent":
					files, err := iceberg.ReadManifestList(bytes.NewReader(load(loc)))
					if err != nil {
						t.Fatal(err)
					}
					snap := meta.SnapshotByID(want.ID)
					var parent *int64
					if snap.ParentSnapshotID == nil {
						parent = &head.ID
					}
					var buf bytes.Buffer
					if err := iceberg.WriteManifestList(2, &buf, want.ID, parent, &snap.SequenceNumber, 0, files); err != nil {
						t.Fatal(err)
					}
					return buf.Bytes(), nil
				case "missing":
					return nil, os.ErrNotExist
				case "swap":
					return load(old.List), nil
				case "empty":
					b := load(loc)
					// The same 16-byte Avro sync marker ends the header and the last block.
					end := bytes.Index(b, b[len(b)-16:]) + 16
					if end >= len(b) {
						t.Fatalf("%s: fixture has no Avro blocks", test.name)
					}
					return b[:end], nil
				case "corrupt":
					b := load(loc)
					b[0] ^= 0xff
					return b, nil
				}
			}
			return load(loc), nil
		}
		selected := meta
		switch test.fault {
		case "total-files-size", "total-delete-files", "total-position-deletes", "total-equality-deletes":
			props := meta.SnapshotByID(want.ID).Summary.Properties
			value := "1"
			if test.fault == "total-files-size" {
				value = meta.SnapshotByID(old.ID).Summary.Properties[test.fault]
				if value == "" || value == props[test.fault] {
					t.Fatal("fixture requires distinct total byte counts before and after the delete")
				}
			}
			match := regexp.MustCompile(fmt.Sprintf(`"%s"\s*:\s*"%s"`, test.fault, regexp.QuoteMeta(props[test.fault])))
			raw := match.ReplaceAllLiteral(load(oracle.Metadata), fmt.Appendf(nil, `"%s":"%s"`, test.fault, value))
			selected, err = table.ParseMetadataBytes(raw)
			if err != nil || selected.SnapshotByID(want.ID).Summary.Properties[test.fault] != value {
				t.Fatalf("%s: failed to change selected snapshot summary: %v", test.name, err)
			}
		}
		if test.fault == "total-records" || test.fault == "records-only" || test.fault == "wrong-records-only" {
			raw := load(oracle.Metadata)
			one := regexp.MustCompile(`"total-records"\s*:\s*"1"`)
			if len(one.FindAllIndex(raw, 2)) != 1 || meta.SnapshotByID(want.ID).Summary.Properties["total-records"] != "1" {
				t.Fatal("fixture requires one live record after deletion")
			}
			if test.fault != "records-only" {
				raw = one.ReplaceAllLiteral(raw, []byte(`"total-records":"2"`))
			}
			if test.fault != "total-records" {
				raw = bytes.ReplaceAll(raw, []byte(`"total-data-files"`), []byte(`"fixture-ignored-file-count"`))
			}
			selected, err = table.ParseMetadataBytes(raw)
			if err != nil {
				t.Fatal(err)
			}
		}
		limit := maxClosureObjects
		if test.fault == "limited-tail" {
			limit = len(want.Manifests) // The list itself uses a slot, so the final manifest cannot fit.
		}
		walk := manifestWalk{objects: limit, manifestReads: -1, manifestBytes: -1, bound: objectLimit}
		got, err := walkSnapshotFiles(t.Context(), selected, want.ID, read, walk)
		if test.wantErr {
			if err == nil || got.list != "" || got.data != nil || got.manifests != nil ||
				len(reads) == 0 || reads[len(reads)-1] != test.target || test.fault == "missing" && !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("%s: got %+v, %v, reads %v", test.name, got, err, reads)
			}
			if test.fault == "limited-tail" && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED ||
				test.fault == "damaged-tail" && errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA {
				t.Fatalf("%s: wrong refusal: %v", test.name, err)
			}
			continue
		}
		var paths []string
		for _, f := range got.data {
			paths = append(paths, f.path)
		}
		slices.Sort(paths)
		if err != nil || got.list != want.List || !slices.Equal(got.manifests, want.Manifests) ||
			!slices.Equal(paths, want.Data) || !slices.Equal(reads, append([]string{want.List}, want.Manifests...)) {
			t.Fatalf("%s: got %+v, %v, reads %v; want %+v", test.name, got, err, reads, want)
		}
	}
}
