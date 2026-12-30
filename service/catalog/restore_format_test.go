//go:build iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"testing"
	"time"

	"github.com/apache/iceberg-go/table"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/element-of-surprise/iceflow/service/internal/staging"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/sizes"
)

// checkRestoreInventoryFirst uses an input with a bad metadata digest as a witness that child admission precedes
// native decoding. A valid inventory reaches the digest refusal; an invalid one must not.
func checkRestoreInventoryFirst(t *testing.T, a tableio.FlatRestoreArgs, child tableio.FlatImageArgs, evolved bool) {
	t.Helper()
	read := tableio.ReadFlatRestore
	if evolved {
		read = tableio.ReadEvolvedRestore
	}
	a.Source.Objects = slices.Clone(a.Source.Objects)
	for i, o := range a.Source.Objects {
		if o.Object.Ref == a.Source.Table.GetMetadata() {
			a.Source.Objects[i].Bytes = bytes.Clone(o.Bytes)
			a.Source.Objects[i].Bytes[0] ^= 1
		}
	}
	for _, test := range []struct {
		name string
		edit func(*tableio.FlatImageArgs)
		want errors.Type
	}{
		{"Error: valid inventory reaches damaged source metadata", nil, errors.TypeCorruptMetadata},
		{"Error: too many child objects", func(c *tableio.FlatImageArgs) { c.Objects = make([]tableio.FlatImageObject, 65) }, errors.TypeResourceExhausted},
		{"Error: child in another scope", func(c *tableio.FlatImageArgs) { c.Scope.Prefix += "/other" }, errors.TypeInvalidArgument},
		{"Error: child reuses a source name", func(c *tableio.FlatImageArgs) { c.Objects = a.Source.Objects[:1] }, errors.TypeInvalidArgument},
		{"Error: child reuses a current name", func(c *tableio.FlatImageArgs) { c.Objects = a.Current.Objects[:1] }, errors.TypeInvalidArgument},
		{"Error: repeated child name", func(c *tableio.FlatImageArgs) { c.Objects = append(slices.Clone(c.Objects), c.Objects[0]) }, errors.TypeInvalidArgument},
	} {
		c := child
		if test.edit != nil {
			test.edit(&c)
		}
		got, err := read(t.Context(), a.Current, a.Source, c)
		if fakeTypeOf(err) != test.want || got.Batch.Wire() != nil {
			t.Fatalf("%s: unexpected restore admission result: %v", test.name, err)
		}
		for _, duplicateSource := range []bool{false, true} {
			current, source := a.Current, a.Source
			image := &current
			if duplicateSource {
				image = &source
			}
			image.Objects = append(slices.Clone(image.Objects), image.Objects[0])
			got, err := read(t.Context(), current, source, child)
			if fakeTypeOf(err) != errors.TypeInvalidArgument || got.Batch.Wire() != nil {
				t.Fatalf("duplicate source=%t: expected inventory refusal before digest check: %v", duplicateSource, err)
			}
		}
	}
}

// checkRestoreSharedList changes only the Avro sync marker in one copy of a selected manifest list. Each
// image still decodes on its own, but the pair describes different bytes at the same immutable name.
func checkRestoreSharedList(t *testing.T, a tableio.FlatRestoreArgs) {
	t.Helper()
	a.Source = a.Current
	a.Source.Objects = slices.Clone(a.Current.Objects)
	for i, o := range a.Source.Objects {
		if o.Object.Role != catalog.RoleIcebergManifestList {
			continue
		}
		marker := o.Bytes[len(o.Bytes)-16:]
		other := bytes.Clone(marker)
		other[0] ^= 1
		o.Bytes = bytes.ReplaceAll(o.Bytes, marker, other)
		o.Object.Ref.Digest = sha256.Sum256(o.Bytes)
		a.Source.Objects[i] = o
		if _, err := tableio.ReadFlatImage(t.Context(), a.Source); err != nil {
			t.Fatalf("re-encoded manifest list no longer decodes independently: %v", err)
		}
		if got, err := tableio.BuildFlatRestore(t.Context(), a); fakeTypeOf(err) != errors.TypeCorruptMetadata || len(got.Objects) != 0 {
			t.Fatalf("conflicting immutable restore inputs returned %d objects, err=%v", len(got.Objects), err)
		}
		return
	}
	t.Fatal("fixture lacks a manifest list")
}

// TestForwardDataRestore builds fresh children of a populated and then a tombstone-only same-schema table from
// separately protected old rows. PyIceberg scans the restored rows and retained snapshots.
// Only private fixture files receive the local image; there is no catalog publication, RESTORE grant check or FK check.
func TestForwardDataRestore(t *testing.T) {
	t.Parallel()
	runForwardRestore(t, false)
}

// TestForwardEvolvedRestore refills populated and empty heads under a retained historical schema; neither an
// ordinary same-schema overwrite check nor the historical selection may be substituted for its current parent.
func TestForwardEvolvedRestore(t *testing.T) {
	t.Parallel()
	runForwardRestore(t, true)
}

// runForwardRestore captures the two private fixture versions and independently verifies the forward replacement.
func runForwardRestore(t *testing.T, evolved bool) {
	t.Helper()
	e := newGGEnv(t, ggOptions{})
	dir := t.TempDir()
	var old, current testBinding
	if evolved {
		old, current = writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: dir, profile: "restore-retention"})
	} else {
		old, current = writeFlatRoots(t, e, false, dir, nil)
	}
	for _, b := range []testBinding{old, current} {
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, b))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	p := attachTableResolver(t, e)
	store := e.fb.client(crClient, 1)
	m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 16), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	pin := e.cursor(4, current.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	capture := func(version int) tableio.FlatCapture {
		t.Helper()
		sid := modelID(t, model.ParseSnapshotID, e.ids[version])
		s, key, err := p.s.AtRecord(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		tb, ok := s.GetTables().Get(model.NewTableName(current.Namespace, current.Table))
		if !ok || tb.GetID() != current.TableID {
			t.Fatal("wrong fixture table")
		}
		c, err := m.CaptureFlat(ctx, p.s, tableio.MetadataRead{Table: tb, Snapshot: sid, Record: key, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	source, base := capture(3), capture(4)
	version := func(c tableio.FlatCapture) tableio.RestoreVersion {
		t.Helper()
		for _, o := range c.Image.Objects {
			if o.Object.Ref == c.Image.Table.GetMetadata() {
				return tableio.RestoreVersion{Table: c.Image.Table, Metadata: o.Bytes}
			}
		}
		t.Fatal("captured image lacks its exact metadata object")
		return tableio.RestoreVersion{}
	}
	if err := tableio.CheckRestoreRegistries(ctx, version(base), version(source)); err != nil {
		t.Fatal(err)
	}
	if same, err := source.Rows.Batch.SameRowBag(ctx, base.Rows.Batch); err != nil || same {
		t.Fatalf("restore fixture must change rows: %v", err)
	}
	ledger, err := disk.New(ctx, disk.Args{QuotaBytes: 2 * sizes.MiB, HeadroomBytes: 1})
	if err != nil {
		t.Fatal(err)
	}
	stage, err := staging.NewScope(ctx, staging.ScopeArgs{Parent: t.TempDir(), Ledger: ledger, MaxFiles: 2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stage.Close(t.Context()); err != nil {
			t.Error(err)
		}
	})
	key := model.NewAttemptKey(model.TransactionID(sha([]byte("format-only restore"))), 1)
	build := tableio.FlatRestoreArgs{Current: base.Image, Source: source.Image, Attempt: key, SnapshotID: 76543, TimestampMS: time.Now().Add(time.Hour).UnixMilli(), Staging: stage, FileBytes: sizes.MiB}
	sorted := build
	sorted.Current.Objects = slices.Clone(build.Current.Objects)
	for i, obj := range sorted.Current.Objects {
		if obj.Object.Ref != base.Image.Table.GetMetadata() {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(obj.Bytes, &fields); err != nil {
			t.Fatal(err)
		}
		fields["sort-orders"] = json.RawMessage(`[{"order-id":0,"fields":[]},{"order-id":1,"fields":[{"source-id":1,"transform":"identity","direction":"asc","null-order":"nulls-first"}]}]`)
		fields["default-sort-order-id"] = json.RawMessage(`1`)
		raw, err := json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		obj.Bytes = raw
		obj.Object.Ref.Digest, obj.Object.Ref.Size = sha256.Sum256(raw), int64(len(raw))
		sorted.Current.Objects[i] = obj
		sorted.Current.Table = sorted.Current.Table.SetMetadata(obj.Object.Ref)
	}
	if got, err := tableio.BuildFlatRestore(ctx, sorted); len(got.Objects) != 0 || fakeTypeOf(err) != errors.TypeUnsupportedOperation {
		t.Fatalf("default sort order not refused by writer: %v", err)
	}
	builder := tableio.BuildFlatRestore
	if evolved {
		builder = tableio.BuildEvolvedRestore
		if got, err := tableio.BuildFlatRestore(ctx, build); err == nil || len(got.Objects) != 0 {
			t.Fatal("same-schema restore unexpectedly accepted an evolved table")
		}
	} else {
		checkRestoreSharedList(t, build)
	}
	child, err := builder(ctx, build)
	if err != nil {
		t.Fatal(err)
	}
	checkRestorePreviousName(t, build, child, evolved)
	checkRestoreInventoryFirst(t, build, child, evolved)

	var restored tableio.FlatTable
	if evolved {
		restored, err = tableio.ReadEvolvedRestore(ctx, base.Image, source.Image, child)
		if _, cause := tableio.ReadFlatOverwrite(ctx, base.Image, child); cause == nil {
			t.Fatal("ordinary overwrite accepted a different selected schema")
		}
		if _, cause := tableio.ReadEvolvedRestore(ctx, source.Image, base.Image, child); cause == nil {
			t.Fatal("evolved restore accepted swapped ancestry")
		}
		oldMeta, cause := table.ParseMetadataBytes(version(source).Metadata)
		if cause != nil {
			t.Fatal(cause)
		}
		baseMeta, cause := table.ParseMetadataBytes(version(base).Metadata)
		if cause != nil {
			t.Fatal(cause)
		}
		var intervening string
		for _, snap := range baseMeta.Snapshots() {
			if oldMeta.SnapshotByID(snap.SnapshotID) == nil && snap.SnapshotID != baseMeta.CurrentSnapshot().SnapshotID {
				intervening = snap.ManifestList
				break
			}
		}
		if intervening == "" {
			t.Fatal("missing intervening snapshot unique to current history")
		}
		checkRestoreForgeries(t, base.Image, source.Image, child, intervening)
	} else {
		restored, err = tableio.ReadFlatRestore(ctx, base.Image, source.Image, child)
		checkRestoreSourceHistory(t, build, child)
		if _, cause := tableio.ReadFlatOverwriteFrom(ctx, base.Image, child, base.Rows.Batch); cause != nil {
			t.Fatalf("restore is not a direct overwrite of the original rows: %v", cause)
		}
		alias := source.Image
		alias.Objects = slices.Clone(source.Image.Objects)
		for i, o := range alias.Objects {
			if o.Object.Ref == source.Image.Table.GetMetadata() {
				o.Object.Ref.Location = child.Table.GetMetadata().Location
				alias.Objects[i] = o
				alias.Table = alias.Table.SetMetadata(o.Object.Ref)
				break
			}
		}
		if _, cause := tableio.ReadFlatImage(ctx, alias); cause != nil {
			t.Fatalf("relocated source does not decode independently: %v", cause)
		}
		if _, cause := tableio.ReadFlatRestore(ctx, base.Image, alias, child); fakeTypeOf(cause) != errors.TypeInvalidArgument {
			t.Fatalf("restore accepted a child at its historical metadata name: %v", cause)
		}
	}
	if err != nil {
		t.Fatal(err)
	}
	if same, err := restored.Batch.SameRowBag(ctx, source.Rows.Batch); err != nil || !same {
		t.Fatalf("not the historical row bag: %v", err)
	}
	if _, err := tableio.ReadFlatOverwrite(ctx, source.Image, child); err == nil {
		t.Fatal("historical version accepted as the overwrite parent")
	}
	writeLocalFlatChild(t, e, dir, child)
	python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
	if python == "" {
		python = "python3"
	}
	verify := func(current, child string, options ...string) {
		t.Helper()
		args := []string{"-B", "../testing/iceberg/restore_readback.py", dir, old.Metadata.Location, current, child}
		cmd := exec.CommandContext(ctx, python, append(args, options...)...)
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("independent restore readback: %v: %s", err, out)
		}
	}
	verify(current.Metadata.Location, child.Table.GetMetadata().Location)
	wire := base.Rows.Batch.Wire()
	wire.Rows = nil
	empty, err := model.FreezeBatch(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	cleared, err := tableio.BuildFlatReplacement(ctx, tableio.FlatReplacementArgs{
		Parent: base.Image, Rows: empty, Schema: base.Rows.Schema, Attempt: model.NewAttemptKey(key.Transaction(), 2),
		SnapshotID: build.SnapshotID + 1, TimestampMS: build.TimestampMS + 1, Staging: stage, FileBytes: sizes.MiB})
	if err != nil {
		t.Fatal(err)
	}
	writeLocalFlatChild(t, e, dir, cleared)
	build.Current, build.Attempt = cleared, model.NewAttemptKey(key.Transaction(), 3)
	build.SnapshotID, build.TimestampMS = build.SnapshotID+2, build.TimestampMS+2
	refilled, err := builder(ctx, build)
	if err != nil {
		t.Fatal(err)
	}
	writeLocalFlatChild(t, e, dir, refilled)
	verify(cleared.Table.GetMetadata().Location, refilled.Table.GetMetadata().Location, "empty-base")
}

// checkRestorePreviousName gives only the historical source a predecessor at the proposed child metadata name.
// The source rows and the ordinary parent-child relationship are unchanged.
func checkRestorePreviousName(t *testing.T, a tableio.FlatRestoreArgs, child tableio.FlatImageArgs, evolved bool) {
	t.Helper()
	source := a.Source
	source.Objects = slices.Clone(source.Objects)
	for i, o := range source.Objects {
		if o.Object.Ref != source.Table.GetMetadata() {
			continue
		}
		var fields map[string]json.RawMessage
		if err := json.Unmarshal(o.Bytes, &fields); err != nil {
			t.Fatal(err)
		}
		var err error
		fields["metadata-log"], err = json.Marshal([]table.MetadataLogEntry{{MetadataFile: child.Table.GetMetadata().Location, TimestampMs: 1}})
		if err != nil {
			t.Fatal(err)
		}
		o.Bytes, err = json.Marshal(fields)
		if err != nil {
			t.Fatal(err)
		}
		o.Object.Ref.Digest, o.Object.Ref.Size = sha256.Sum256(o.Bytes), int64(len(o.Bytes))
		source.Objects[i], source.Table = o, source.Table.SetMetadata(o.Object.Ref)
	}
	if _, err := tableio.ReadFlatImage(t.Context(), source); err != nil {
		t.Fatal("invalid source fixture", err)
	}
	read := tableio.ReadFlatRestore
	if evolved {
		read = tableio.ReadEvolvedRestore
	}
	if got, err := read(t.Context(), a.Current, source, child); fakeTypeOf(err) != errors.TypeInvalidArgument || got.Batch.Wire() != nil {
		t.Fatalf("restore accepted a child at a historical predecessor name: %v", err)
	}
}

// checkRestoreSourceHistory adds a noncurrent snapshot to the source alone. Its ID, missing parent ID or
// manifest list must not be reused by an otherwise valid child, even though no historical file is opened.
func checkRestoreSourceHistory(t *testing.T, a tableio.FlatRestoreArgs, child tableio.FlatImageArgs) {
	t.Helper()
	var list string
	for _, o := range child.Objects {
		if o.Object.Role == catalog.RoleIcebergManifestList {
			list = o.Object.Ref.Location
		}
	}
	if list == "" {
		t.Fatal("child has no manifest list")
	}
	for _, test := range []struct {
		name        string
		id, parent  int64
		list        string
		idCollision bool
	}{
		{"Error: child defines a source-only ID", a.SnapshotID, 1, "old-list", true},
		{"Error: child reuses the missing parent of a source snapshot", 2, a.SnapshotID, "old-list", true},
		{"Error: child list is already named in historical metadata", 2, 1, list, false},
	} {
		b := a
		b.Source.Objects = slices.Clone(a.Source.Objects)
		for i, o := range b.Source.Objects {
			if o.Object.Ref != a.Source.Table.GetMetadata() {
				continue
			}
			var fields map[string]json.RawMessage
			var snaps []json.RawMessage
			if err := json.Unmarshal(o.Bytes, &fields); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(fields["snapshots"], &snaps); err != nil {
				t.Fatal(err)
			}
			extra, err := json.Marshal(map[string]any{"snapshot-id": test.id, "parent-snapshot-id": test.parent,
				"timestamp-ms": 1, "sequence-number": 0, "manifest-list": test.list})
			if err != nil {
				t.Fatal(err)
			}
			fields["snapshots"], err = json.Marshal(append(snaps, extra))
			if err != nil {
				t.Fatal(err)
			}
			o.Bytes, err = json.Marshal(fields)
			if err != nil {
				t.Fatal(err)
			}
			o.Object.Ref.Digest, o.Object.Ref.Size = sha256.Sum256(o.Bytes), int64(len(o.Bytes))
			b.Source.Objects[i], b.Source.Table = o, b.Source.Table.SetMetadata(o.Object.Ref)
		}
		if _, err := tableio.ReadFlatImage(t.Context(), b.Source); err != nil {
			t.Fatal(test.name, "invalid source fixture", err)
		}
		if got, err := tableio.ReadFlatRestore(t.Context(), b.Current, b.Source, child); fakeTypeOf(err) != errors.TypeInvalidArgument || got.Batch.Wire() != nil {
			t.Errorf("%s: verifier returned rows=%v err=%v", test.name, got.Batch.Wire() != nil, err)
		}
		if test.idCollision {
			if got, err := tableio.BuildFlatRestore(t.Context(), b); fakeTypeOf(err) != errors.TypeInvalidArgument || len(got.Objects) != 0 {
				t.Errorf("%s: builder returned objects=%d err=%v", test.name, len(got.Objects), err)
			}
		}
	}
}

// writeLocalFlatChild creates only fresh files in the private fixture for independent native readback.
func writeLocalFlatChild(t *testing.T, e *ggEnv, dir string, child tableio.FlatImageArgs) {
	t.Helper()
	for _, o := range child.Objects {
		rel, err := genesisRel(e.genesis.Scope, o.Object.Ref.Location)
		if err != nil || !filepath.IsLocal(rel) {
			t.Fatalf("invalid output: %v", err)
		}
		path := filepath.Join(dir, e.genesis.Scope.Prefix, rel)
		if err := os.MkdirAll(filepath.Dir(path), 0700); err != nil {
			t.Fatal(err)
		}
		f, err := os.OpenFile(path, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			t.Fatal(err)
		}
		_, writeErr := f.Write(o.Bytes)
		closeErr := f.Close()
		if writeErr != nil || closeErr != nil {
			t.Fatalf("writing private output: %v; close: %v", writeErr, closeErr)
		}
	}
}

// checkRestoreForgeries supplies internally rehashed files so digest checks alone cannot reject a forgery.
func checkRestoreForgeries(t *testing.T, base, source, child tableio.FlatImageArgs, intervening string) {
	t.Helper()
	tests := []struct {
		name        string
		list        bool
		mark, alias string
	}{
		{"Error: invalid manifest schema header", false, "schema-id\x020", "schema-id\x02x"},
		{"Error: missing embedded schema ID must not default to zero", false, `"schema-id":0`, `"ignore-id":0`},
		{"Error: embedded schema ID with a case alias", false, `"schema-id":0`, `"SCHEMA-ID":0`},
		{"Error: child list aliases an intervening snapshot", true, "", ""},
	}
	for _, test := range tests {
		image := child
		image.Objects = slices.Clone(child.Objects)
		var list string
		for i, o := range image.Objects {
			if o.Object.Role == catalog.RoleIcebergManifestList && test.list {
				list = o.Object.Ref.Location
				image.Objects[i].Object.Ref.Location = intervening
			}
		}
		changed := false
		for i, o := range image.Objects {
			var body []byte
			switch {
			case test.list && o.Object.Role == catalog.RoleIcebergMetadata:
				if list == "" || bytes.Count(o.Bytes, []byte(list)) != 1 {
					t.Fatal("expected one new snapshot list in child metadata")
				}
				body = bytes.Replace(o.Bytes, []byte(list), []byte(intervening), 1)
			case !test.list && o.Object.Role == catalog.RoleIcebergManifest:
				mark := []byte(test.mark)
				if bytes.Count(o.Bytes, mark) != 1 {
					t.Fatal("expected the OCF schema-id header for historical schema zero")
				}
				body = bytes.Replace(o.Bytes, mark, []byte(test.alias), 1)
			default:
				continue
			}
			changed = true
			o.Bytes, o.Object.Ref.Digest, o.Object.Ref.Size = body, sha256.Sum256(body), int64(len(body))
			image.Objects[i] = o
			if o.Object.Role == catalog.RoleIcebergMetadata {
				image.Table = image.Table.SetMetadata(o.Object.Ref)
			}
		}
		if !changed {
			t.Fatal("missing restore fixture file")
		}
		if _, err := tableio.ReadEvolvedRestore(t.Context(), base, source, image); err == nil {
			t.Errorf("%s: accepted changed child", test.name)
		}
	}
}
