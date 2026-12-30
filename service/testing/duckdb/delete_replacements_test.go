package duckdb_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"slices"
	"strings"
	"testing"
	"uuid"

	ice "github.com/apache/iceberg-go"
	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// cascadeImageFixture writes only local disposable staging files; all native graphs remain in memory.
type cascadeImageFixture struct {
	scope catalog.Scope
	stage staging.Scope
	key   model.AttemptKey
}

// original constructs the two-row unpartitioned source of one of this fixture's four-long-column tables.
func (f cascadeImageFixture) original(t *testing.T, tb model.ImTable, r integrity.DeleteRelation) tableio.FlatImageArgs {
	t.Helper()
	ctx := t.Context()
	image := tableio.FlatImageArgs{Scope: f.scope, Table: tb}
	name := func(role catalog.ObjectRole) string {
		t.Helper()
		path, err := f.scope.IcebergOutput(ctx, tb.GetName(), f.key, uuid.New(), role)
		if err != nil {
			t.Fatal(err)
		}
		return path
	}
	add := func(path string, role catalog.ObjectRole, data []byte) model.ObjectRef {
		ref := model.ObjectRef{Location: path, Size: int64(len(data)), Digest: sha256.Sum256(data)}
		image.Objects = append(image.Objects, tableio.FlatImageObject{Object: catalog.ClosureObject{Role: role, Ref: ref}, Bytes: data})
		return ref
	}
	file, seal, err := tableio.StageFlatParquet(ctx, tableio.FlatTable{Schema: r.Schema, Batch: r.Before}, f.stage, 32*sizes.KiB)
	if err != nil {
		t.Fatal(err)
	}
	data := make([]byte, seal.Size)
	if n, err := file.ReadAt(ctx, data, 0); n != len(data) || err != nil && err != io.EOF {
		t.Fatalf("short original file: %v", err)
	}
	if err := file.Close(ctx); err != nil {
		t.Fatal(err)
	}
	d := add(name(catalog.RoleData), catalog.RoleData, data)
	var fields []ice.NestedField
	for _, field := range r.Schema.Wire().Fields {
		fields = append(fields, ice.NestedField{ID: int(field.Id), Name: field.Name, Type: ice.Int64Type{}})
	}
	schema := ice.NewSchema(0, fields...)
	native, err := json.Marshal(schema)
	if err != nil {
		t.Fatal(err)
	}
	df, err := ice.NewDataFileBuilder(*ice.UnpartitionedSpec, ice.EntryContentData, d.Location, ice.ParquetFile,
		nil, nil, nil, int64(r.Before.NumRows()), d.Size)
	if err != nil {
		t.Fatal(err)
	}
	const snapshot = 7
	var manifest, list bytes.Buffer
	entry := ice.NewManifestEntry(ice.EntryStatusADDED, nil, nil, nil, df.Build())
	m, err := ice.WriteManifest(name(catalog.RoleIcebergManifest), &manifest, 2, *ice.UnpartitionedSpec, schema, snapshot, []ice.ManifestEntry{entry})
	if err != nil {
		t.Fatal(err)
	}
	add(m.FilePath(), catalog.RoleIcebergManifest, manifest.Bytes())
	seq := int64(1)
	if err := ice.WriteManifestList(2, &list, snapshot, nil, &seq, 0, []ice.ManifestFile{m}); err != nil {
		t.Fatal(err)
	}
	l := add(name(catalog.RoleIcebergManifestList), catalog.RoleIcebergManifestList, list.Bytes())
	path := name(catalog.RoleIcebergMetadata)
	raw := fmt.Appendf(nil, `{"format-version":2,"table-uuid":%q,"location":%q,"last-sequence-number":1,
	"last-updated-ms":10,"last-column-id":4,"schemas":[%s],"current-schema-id":0,"partition-specs":[{"spec-id":0,"fields":[]}],
	"default-spec-id":0,"last-partition-id":999,"sort-orders":[{"order-id":0,"fields":[]}],"default-sort-order-id":0,
	"current-snapshot-id":7,"snapshots":[{"snapshot-id":7,"timestamp-ms":10,"sequence-number":1,"manifest-list":%q}]}`,
		tb.GetID().String(), strings.Split(path, "/attempts/")[0], native, l.Location)
	image.Table = tb.SetMetadata(add(path, catalog.RoleIcebergMetadata, raw))
	return image
}

// checkCascadeReplacements runs the real typed predicate and CASCADE on two independently reopened native parents.
// The pair must cover both changed tables and neither graph comparison may consume the pending FK checks.
func checkCascadeReplacements(t *testing.T, in integrity.SnapshotDeleteInput, req model.Request, child model.TableID) {
	t.Helper()
	ctx := t.Context()
	ledger, err := disk.New(ctx, disk.Args{QuotaBytes: 64 * sizes.KiB, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	stage, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: ledger, MaxFiles: 1})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := stage.Close(ctx); err != nil {
			t.Error(err)
		}
	}()
	tx := model.TransactionID(strings.Repeat("a", 64))
	f := cascadeImageFixture{catalog.Scope{Account: "fixture", Container: "warehouse"}, stage, model.NewAttemptKey(tx, 1)}
	parents := map[model.TableID]tableio.FlatImageArgs{}
	relations := map[model.TableID]integrity.DeleteRelation{}
	snap := in.Snapshot.Mutable()
	for name, tb := range snap.Tables {
		g := f.original(t, tb, in.Relations[tb.GetID()])
		rows, err := tableio.ReadFlatImage(ctx, g)
		if err != nil {
			t.Fatal(err)
		}
		snap.Tables[name], parents[tb.GetID()] = g.Table, g
		relations[tb.GetID()] = integrity.DeleteRelation{Schema: rows.Schema, Before: rows.Batch}
	}
	in.Snapshot, in.Relations = snap.Immutable(), relations
	p, err := integrity.PreviewRequestDelete(ctx, in, req, 0)
	if err != nil {
		t.Fatal(err)
	}
	debt := slices.Clone(p.Observation.Deferred)
	if len(debt) == 0 || p.Changed().Len() != 2 {
		t.Fatal("expected two changed tables and outstanding FK checks")
	}
	captured := integrity.CapturedDeletePreview{Preview: p, Parents: parents}
	build := integrity.DeleteBuildArgs{Scope: f.scope, Attempt: model.NewAttemptKey(tx, 2), TimestampMS: 20, Staging: stage,
		FileBytes: 32 * sizes.KiB, Objects: 8, Bytes: sizes.MiB, Snapshots: map[model.TableID]int64{in.Target: 8, child: 9}}
	built, err := captured.BuildReplacements(ctx, build)
	if err != nil || len(built.Pairs) != 2 {
		t.Fatalf("complete build failed: %v", err)
	}
	pairs := built.Pairs
	var descriptors []catalog.ClosureObject
	for id, d := range pairs {
		for _, file := range d.Child.Objects {
			descriptors = append(descriptors, file.Object)
			if file.Object.Role == catalog.RoleIcebergMetadata {
				m, err := table.ParseMetadataBytes(file.Bytes)
				if err != nil || m.CurrentSnapshot() == nil || m.CurrentSnapshot().SnapshotID != build.Snapshots[id] {
					t.Fatalf("table %s did not receive its proposed snapshot ID: %v", id, err)
				}
			}
		}
	}
	slices.SortFunc(descriptors, func(a, b catalog.ClosureObject) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	if !slices.Equal(descriptors, built.Outputs) {
		t.Fatal("returned descriptors differ from actual child objects")
	}
	checkCascadeReadback(t, p, integrity.DeleteOutputArgs{Scope: f.scope, Attempt: build.Attempt, Pairs: pairs,
		Objects: build.Objects, Bytes: build.Bytes}, descriptors)
	limited := build
	limited.Objects = len(built.Outputs) - 1
	if partial, err := captured.BuildReplacements(ctx, limited); partial != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
		t.Fatalf("aggregate limit returned a partial replacement set or wrong refusal: %v", err)
	}

	limited = build
	limited.Snapshots = map[model.TableID]int64{in.Target: 8, {}: 9}
	if partial, err := captured.BuildReplacements(ctx, limited); partial != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("snapshot ID allocated to unrelated table in place of child: %v", err)
	}
	limited.Snapshots = map[model.TableID]int64{in.Target: 8, child: 7}
	if partial, err := captured.BuildReplacements(ctx, limited); partial != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("reused child snapshot ID returned a partial build or wrong refusal: %v", err)
	}
	swapped := captured
	swapped.Parents = maps.Clone(parents)
	swapped.Parents[in.Target], swapped.Parents[child] = parents[child], parents[in.Target]
	if partial, err := swapped.BuildReplacements(ctx, build); partial != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("swapped same-schema build parents: %v", err)
	}
	if err := p.CheckReplacements(ctx, f.scope, pairs); err != nil || !slices.Equal(debt, p.Observation.Deferred) {
		t.Fatalf("valid two-table replacement refused or debt changed: %v", err)
	}
	checkCascadeInventory(t, p, integrity.DeleteOutputArgs{Scope: f.scope, Attempt: model.NewAttemptKey(tx, 2), Pairs: pairs}, child)
	wrong := f.scope
	wrong.Account = "otherfixture"
	if err := p.CheckReplacements(ctx, wrong, pairs); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("locations alone identified the wrong account: %v", err)
	}
	for _, test := range []struct {
		name   string
		change func(*model.ObjectRef)
	}{
		{"Error: selected metadata has another known length", func(r *model.ObjectRef) { r.Size++ }},
		{"Error: selected metadata at the same path has another digest", func(r *model.ObjectRef) { r.Digest[0] ^= 1 }},
	} {
		input := in
		s := input.Snapshot.Mutable()
		base := parents[child].Table
		name, ref := base.GetName(), base.GetMetadata()
		test.change(&ref)
		s.Tables[name] = base.SetMetadata(ref)
		input.Snapshot = s.Immutable()
		other, err := integrity.PreviewRequestDelete(ctx, input, req, 0)
		if err != nil {
			t.Fatal(err)
		}
		if err := other.CheckReplacements(ctx, f.scope, pairs); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Fatalf("%s: %v", test.name, err)
		}
	}
	// Change only a non-key value of the row that will disappear. Neither the child delta nor the survivor
	// comparison alone can distinguish this fabricated analysis input from the actual parent.
	in.Relations = maps.Clone(in.Relations)
	target := in.Relations[in.Target]
	wire := target.Before.Wire()
	for _, row := range wire.Rows {
		if row.Values[0].GetInteger() == 10 {
			row.Values[3].Value = &pb.Scalar_Integer{Integer: 123}
		}
	}
	target.Before, err = model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	in.Relations[in.Target] = target
	changed, err := integrity.PreviewRequestDelete(ctx, in, req, 0)
	if err != nil || changed.Changed().Len() != 2 {
		t.Fatalf("expected a successful analysis with the same changed tables: %v", err)
	}
	for id, rows := range p.Changed().All() {
		if err := changed.CheckSurvivors(ctx, id, rows); err != nil {
			t.Fatalf("changed-input control unexpectedly differs on survivors: %v", err)
		}
	}
	if err := changed.CheckReplacements(ctx, f.scope, pairs); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("replacement accepted a substituted pre-operation row: %v", err)
	}
	pairs[in.Target], pairs[child] = pairs[child], pairs[in.Target]
	if err := p.CheckReplacements(ctx, f.scope, pairs); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("swapped same-schema replacements not refused: %v", err)
	}
	pairs[in.Target], pairs[child] = pairs[child], pairs[in.Target]
	delete(pairs, child)
	if err := p.CheckReplacements(ctx, f.scope, pairs); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
		t.Fatalf("missing cascaded replacement not refused: %v", err)
	}
}

// checkCascadeReadback observes all built files in order, or no descriptor list on local or remote failure.
func checkCascadeReadback(t *testing.T, p *integrity.DeletePreview, a integrity.DeleteOutputArgs, want []catalog.ClosureObject) {
	t.Helper()
	stored := map[string][]byte{}
	for _, pair := range a.Pairs {
		for _, f := range pair.Child.Objects {
			stored[f.Object.Ref.Location] = bytes.Clone(f.Bytes)
		}
	}
	for _, test := range []struct {
		name          string
		budget, calls int
		fault         int
		stop          bool
		kind          pb.ErrorKind
	}{
		{"Success: every file of both replacements", len(want), len(want), -1, false, 0},
		{"Error: entire set must fit before first read", len(want) - 1, 0, -1, false, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: second payload corrupt with matching descriptor", len(want), 2, 1, false, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: last payload corrupt after all preceding reads", len(want), len(want), len(want) - 1, false, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA},
		{"Error: cancellation during second GET", len(want), 2, 1, true, pb.ErrorKind_ERROR_KIND_CANCELED},
	} {
		calls := 0
		ctx, cancel := context.WithCancel(t.Context())
		a.Objects = test.budget
		get := func(ctx context.Context, loc string) (blob.Object, error) {
			if calls >= len(want) || want[calls].Ref.Location != loc {
				t.Fatalf("%s: unexpected GET %d: %s", test.name, calls, loc)
			}
			body := bytes.Clone(stored[loc])
			if calls == test.fault && test.stop {
				cancel()
			} else if calls == test.fault {
				body[len(body)-1] ^= 1
			}
			ref := want[calls].Ref
			calls++
			return blob.Object{Body: io.NopCloser(bytes.NewReader(body)), Ref: ref, ETag: `"1"`}, nil
		}
		got, err := p.ReadbackOutputs(ctx, integrity.DeleteReadbackArgs{Outputs: a, Get: get})
		cancel()
		wantErr := test.kind != 0
		if (err != nil) != wantErr || calls != test.calls || wantErr && got != nil || !wantErr && !slices.Equal(got, want) ||
			wantErr && errors.Details(err).GetKind() != test.kind || wantErr && !test.stop && !errors.Is(err, errors.ErrPermanent) {
			t.Fatalf("%s: calls=%d, outputs=%d: %v", test.name, calls, len(got), err)
		}
	}
}
