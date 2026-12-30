package catalog_test

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestConfirmIndexedRewrite interleaves native and index names into one attempt inventory. Every local descriptor
// must pass before any I/O, and every durable intent must exist before any stored payload can justify the result.
// Its second constraint has a count run while the first has none; the one-key API must still refuse both together.
func TestConfirmIndexedRewrite(t *testing.T) {
	t.Parallel()
	x := ruWriter(t)
	reg, ctx := x.pinned.Registration, t.Context()
	scope, target := x.e.genesis.Scope, model.NewTableName("sales", "orders")
	key := model.NewAttemptKey(reg.Transaction, reg.Attempt)
	source := catalog.Scope{Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix}
	a, err := source.IcebergAttempt(ctx, key)
	if err != nil {
		t.Fatal(err)
	}
	f := catalog.IndexFile{Table: target, Constraint: uuid.New().String(), ID: uuid.New(), Role: catalog.RoleIndexManifest}
	loc, err := a.IndexOutput(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	file := func(role catalog.ObjectRole, loc string) catalog.IcebergOutputFile {
		raw := []byte{byte(role)}
		ref := model.ObjectRef{Location: loc, Size: 1, Digest: sha256.Sum256(raw)}
		return catalog.IcebergOutputFile{Table: target, Object: catalog.ClosureObject{Role: role, Ref: ref}, Bytes: raw}
	}
	manifest := file(f.Role, loc)
	args := catalog.IndexConfirmArgs{Registration: reg, Limit: 4096,
		Files: []catalog.IndexPayload{{File: f, Ref: manifest.Object.Ref, Bytes: manifest.Bytes}}}
	var native []catalog.IcebergOutputFile
	for _, role := range []catalog.ObjectRole{catalog.RoleData, catalog.RoleIcebergMetadata} {
		loc, err := source.IcebergOutput(ctx, target, key, uuid.New(), role)
		if err != nil {
			t.Fatal(err)
		}
		native = append(native, file(role, loc))
	}
	peer, damaged := native[0], native[1]
	peer.Table = model.NewTableName("sales", "items")
	damaged.Bytes = manifest.Bytes
	for _, test := range []struct {
		name  string
		files []catalog.IcebergOutputFile
	}{
		{"Error: no native output", nil},
		{"Error: different target", []catalog.IcebergOutputFile{peer}},
		{"Error: index passed off as native", []catalog.IcebergOutputFile{manifest}},
		{"Error: duplicate native descriptor", []catalog.IcebergOutputFile{native[0], native[0]}},
		{"Error: native inputs unsorted", []catalog.IcebergOutputFile{native[1], native[0]}},
		{"Error: damaged final native body", []catalog.IcebergOutputFile{native[0], damaged}},
	} {
		mark := len(x.e.fb.events())
		r, raw, err := x.p.s.ConfirmIndexedRewrite(ctx, args, test.files)
		if err == nil || raw != nil || r != (model.ObjectRef{}) || len(x.e.fb.events()) != mark {
			t.Fatal(test.name, "partial result or catalog I/O", err)
		}
	}
	want := []catalog.IcebergOutputFile{native[0], manifest, native[1]}
	for i, v := range want {
		rel, err := genesisRel(scope, v.Object.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		x.e.fb.seed(rel, v.Bytes)
		if i == len(want)-1 {
			if r, raw, err := x.p.s.ConfirmIndexedRewrite(ctx, args, native); err == nil || raw != nil || r != (model.ObjectRef{}) {
				t.Fatal("index and present native files substituted for final native intent", err)
			}
		}
		if err := x.p.s.RecordUploadOnce(ctx, catalog.UploadArgs{Registration: reg, Object: v.Object}); err != nil {
			t.Fatal(err)
		}
	}
	r, raw, err := x.p.s.ConfirmIndexedRewrite(ctx, args, native)
	var inv storage.InventoryRecord
	if err != nil || r.Size != int64(len(raw)) || r.Digest != sha256.Sum256(raw) || inv.UnmarshalVT(raw) != nil ||
		inv.TransactionId != string(reg.Transaction) || inv.AttemptId != uint64(reg.Attempt) || len(inv.Objects) != len(want) {
		t.Fatal("wrong combined inventory", err)
	}
	for i, v := range want {
		o := inv.Objects[i]
		if o.Location != v.Object.Ref.Location || o.Sha256 != codecHex(v.Object.Ref.Digest) || o.ByteLength != 1 {
			t.Fatal("wrong combined object", i)
		}
	}
	second := uuid.New().String()
	files := slices.Clone(args.Files)
	for _, role := range []catalog.ObjectRole{catalog.RoleIndexManifest, catalog.RoleIndexRun} {
		f := catalog.IndexFile{Table: target, Constraint: second, ID: uuid.New(), Role: role}
		loc, err := a.IndexOutput(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		out := file(role, loc)
		files = append(files, catalog.IndexPayload{File: f, Ref: out.Object.Ref, Bytes: out.Bytes})
	}
	joined := catalog.IndexedFiles{Index: []catalog.IndexPayload{files[0], files[2]}, Native: native, Limit: args.Limit}
	byName := func(a, b catalog.IndexPayload) int { return strings.Compare(a.Ref.Location, b.Ref.Location) }
	slices.SortFunc(joined.Index, byName)
	mark := len(x.e.fb.events())
	if r, raw, err := x.p.s.ConfirmRebuiltFiles(ctx, reg, joined); err == nil || raw != nil || r != (model.ObjectRef{}) || len(x.e.fb.events()) != mark {
		t.Fatal("run with only the other constraint's manifest reached storage", err)
	}
	joined.Index = slices.Clone(files)
	slices.SortFunc(joined.Index, byName)
	if _, err := a.CheckIndexedFiles(ctx, joined); err == nil {
		t.Fatal("single-key inventory accepted multiple constraints")
	}
	local, err := a.CheckRebuiltFiles(ctx, joined)
	if err != nil || len(local.Files) != 5 {
		t.Fatal("combined inventory failed", err)
	}
	for _, f := range files[1:] {
		if err := x.p.s.RecordUploadOnce(ctx, catalog.UploadArgs{Registration: reg, Object: catalog.ClosureObject{Role: f.File.Role, Ref: f.Ref}}); err != nil {
			t.Fatal(err)
		}
		if r, raw, err := x.p.s.ConfirmRebuiltFiles(ctx, reg, joined); err == nil || raw != nil || r != (model.ObjectRef{}) {
			t.Fatal("partial second baseline confirmed", err)
		}
		rel, err := genesisRel(scope, f.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		x.e.fb.seed(rel, f.Bytes)
	}
	r, raw, err = x.p.s.ConfirmRebuiltFiles(ctx, reg, joined)
	inv.Reset()
	if err != nil || r != local.Ref || !slices.Equal(raw, local.Bytes) || inv.UnmarshalVT(raw) != nil || len(inv.Objects) != len(local.Files) {
		t.Fatal("stored and local combined inventories differ", err)
	}
	for i, o := range inv.Objects {
		if o.Location != local.Files[i].Object.Ref.Location || i != 0 && o.Location <= inv.Objects[i-1].Location {
			t.Fatal("combined inventory not globally ordered")
		}
	}
}

// TestConfirmIndexInventory checks original local bytes before I/O, then durable upload intents before payloads.
// The registered writer uses opaque fixture bytes: confirmation is not semantic verification of an index.
func TestConfirmIndexInventory(t *testing.T) {
	t.Parallel()
	x := ruWriter(t)
	reg, ctx := x.pinned.Registration, t.Context()
	a, err := x.p.s.IcebergAttempt(ctx, model.NewAttemptKey(reg.Transaction, reg.Attempt))
	if err != nil {
		t.Fatal(err)
	}
	id := uuid.New().String()
	var files []catalog.IndexPayload
	for _, role := range []catalog.ObjectRole{catalog.RoleIndexManifest, catalog.RoleIndexRun} {
		f := catalog.IndexFile{Table: model.NewTableName("sales", "orders"), Constraint: id, ID: uuid.New(), Role: role}
		loc, err := a.IndexOutput(ctx, f)
		if err != nil {
			t.Fatal(err)
		}
		raw := []byte{1, byte(role)}
		ref := model.ObjectRef{Location: loc, Size: int64(len(raw)), Digest: sha256.Sum256(raw)}
		files = append(files, catalog.IndexPayload{File: f, Ref: ref, Bytes: raw})
	}
	manifest, run := files[0], files[1]
	slices.SortFunc(files, func(a, b catalog.IndexPayload) int { return strings.Compare(a.Ref.Location, b.Ref.Location) })
	check := func(files []catalog.IndexPayload, limit int) (model.ObjectRef, []byte, error) {
		return x.p.s.ConfirmIndexInventory(ctx, catalog.IndexConfirmArgs{Registration: reg, Files: files, Limit: limit})
	}
	wrong := manifest
	wrong.File.Constraint = uuid.New().String()
	damaged := manifest
	damaged.Bytes = run.Bytes
	for _, test := range []struct {
		name  string
		files []catalog.IndexPayload
		limit int
	}{
		{"Error: no manifest", []catalog.IndexPayload{run}, 2048},
		{"Error: wrong constraint directory", []catalog.IndexPayload{wrong}, 2048},
		{"Error: wrong local bytes", []catalog.IndexPayload{damaged}, 2048},
		{"Error: repeated role", []catalog.IndexPayload{manifest, manifest}, 2048},
		{"Error: unordered files", []catalog.IndexPayload{files[1], files[0]}, 2048},
		{"Error: inventory byte bound", files, 1},
	} {
		mark := len(x.e.fb.events())
		if ref, raw, err := check(test.files, test.limit); err == nil || raw != nil || ref != (model.ObjectRef{}) || len(x.e.fb.events()) != mark {
			t.Fatal(test.name, "partial result or storage I/O:", err)
		}
	}
	seed := func(f catalog.IndexPayload, raw []byte) {
		rel, err := genesisRel(x.e.genesis.Scope, f.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		x.e.fb.seed(rel, raw)
	}
	for _, f := range files {
		seed(f, f.Bytes)
	}
	declare := func(f catalog.IndexPayload) {
		if err := x.p.s.RecordUploadOnce(ctx, catalog.UploadArgs{Registration: reg, Object: catalog.ClosureObject{Role: f.File.Role, Ref: f.Ref}}); err != nil {
			t.Fatal(err)
		}
	}
	declare(manifest)
	if ref, raw, err := check(files, 2048); err == nil || raw != nil || ref != (model.ObjectRef{}) {
		t.Fatal("present undeclared run was accepted", err)
	}
	declare(run)
	seed(run, manifest.Bytes)
	if ref, raw, err := check(files, 2048); err == nil || raw != nil || ref != (model.ObjectRef{}) {
		t.Fatal("stored bytes disagree with the declared run", err)
	}
	seed(run, run.Bytes)
	for _, want := range [][]catalog.IndexPayload{{manifest}, files} {
		ref, raw, err := check(want, 2048)
		var got storage.InventoryRecord
		if err != nil || ref.Size != int64(len(raw)) || ref.Digest != sha256.Sum256(raw) || got.UnmarshalVT(raw) != nil ||
			got.TransactionId != string(reg.Transaction) || got.AttemptId != uint64(reg.Attempt) || len(got.Objects) != len(want) {
			t.Fatal("incorrect confirmed inventory", err)
		}
		for i, o := range got.Objects {
			if o.Location != want[i].Ref.Location || o.Sha256 != codecHex(want[i].Ref.Digest) || o.ByteLength != uint64(len(want[i].Bytes)) {
				t.Fatal("incorrect confirmed file", i)
			}
		}
	}
}
