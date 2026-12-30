//go:build iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"crypto/sha256"
	"encoding/binary"
	"os"
	"path/filepath"
	"slices"
	"testing"
	"time"
	"uuid"

	"github.com/apache/iceberg-go/table"
	"github.com/cockroachdb/pebble/bloom"
	"github.com/cockroachdb/pebble/sstable"
	"github.com/cockroachdb/pebble/vfs"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/index"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
)

// TestNativeIndexBaseline builds a local FK index for a protected capture with two referencing rows,
// and zero-run UNIQUE indexes for an empty table and a nonempty table with a partially NULL composite key.
// Both have a current native snapshot and need only a manifest at its exact byte limit, not a count run.
// It also compares fixture-installed
// baselines, including a partitioned two-key PK, with protected scans, checks supplied metadata lengths, compares protected builds with local image builds,
// and refuses local replay under a conflicting hydrated schema. A cold copy of the FK case must recover both index
// objects or report no closure. Read-only decimal and fixed-width binary baselines must replay and answer exact
// counts without making their native images rewrite-compatible. Installing a fixture record is not a writer publication.
func TestNativeIndexBaseline(t *testing.T) {
	t.Parallel()
	for _, profile := range []string{"self-update", "empty", "one-sibling", "decimal-read", "fixed-read"} {
		projection := profile == "decimal-read" || profile == "fixed-read"
		e := newGGEnv(t, ggOptions{epoch: time.Now().UTC()})
		e.control.policy.Acquisitions = 128
		var nativeFiles []model.ObjectRef
		old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: t.TempDir(), profile: profile, history: &nativeFiles})
		if profile == "one-sibling" {
			current = old
		}
		tb := ggTable(e, current)
		const id = "00000000-0000-4000-8000-000000000057"
		tb.Constraints = []*pb.Constraint{ckUnique(id, "uk", false, 1)}
		if projection {
			tb.Constraints = []*pb.Constraint{ckUnique(id, "uk", false, 2)}
		}
		if profile == "one-sibling" {
			tb.Constraints = []*pb.Constraint{ckUnique(id, "uk", false, 1, 3)}
		}
		if profile == "self-update" {
			pk := ckPK("00000000-0000-4000-8000-000000000056", "pk", 1)
			fk := ckFK(id, "parent_fk", current.TableID, pk.Id, pb.ReferenceAction_REFERENCE_ACTION_NO_ACTION)
			fk.GetForeignKey().ChildFieldIds = []int32{2}
			tb.Constraints = []*pb.Constraint{pk, fk}
		}
		ptr := e.publish(e.fb.clock.Now(), tb)
		e.fb.seed(ptr.Rel, ptr.Raw)
		p := attachTableResolver(t, e)
		store := e.fb.client(crClient, 1)
		files := crCache(t, store, crDir(t), 16)
		m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: files, UploadLimit: 1})
		if err != nil {
			t.Fatal(err)
		}
		pin := e.cursor(3, current.TableID)
		ctx := auth.WithPrincipal(t.Context(), pin.Principal)
		s, key, err := p.s.AtRecord(ctx, pin.Snapshot)
		if err != nil {
			t.Fatal(err)
		}
		head, ok := s.GetTables().Get(model.NewTableName(current.Namespace, current.Table))
		if !ok {
			t.Fatal("selected table is absent")
		}
		selection := tableio.MetadataRead{Table: head, Snapshot: pin.Snapshot, Record: key, Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second}
		capture := m.CaptureFlat
		if projection {
			if _, err := capture(ctx, p.s, selection); fakeTypeOf(err) != errors.TypeUnsupportedOperation {
				t.Fatal("expected rewrite capture to refuse read-only schema", err)
			}
			capture = m.CaptureProjection
		}
		c, err := capture(ctx, p.s, selection)
		if err != nil {
			t.Fatal(err)
		}
		args := index.BaselineArgs{Image: c.Image, Attempt: model.NewAttemptKey(model.TransactionID(sha([]byte("index fixture"))), 1),
			Constraint: id, ManifestID: uuid.New(), RunID: uuid.New(), Keys: 1, Rows: 2, KeyBytes: 10, ManifestBytes: sizes.KiB * 4, RunBuffer: make([]byte, sizes.KiB*8)}
		if profile == "decimal-read" {
			args.Keys, args.Rows, args.KeyBytes = 3, 4, 20
		} else if profile == "fixed-read" {
			args.Keys, args.Rows, args.KeyBytes = 2, 3, 22
		}
		if profile == "one-sibling" {
			args.KeyBytes = 20
			rows := c.Rows.Batch.Wire().GetRows()
			if len(rows) != 1 || rows[0].Values[0].GetInteger() != 1 || rows[0].Values[2].GetNull() == nil {
				t.Fatal("expected a live row with a partially NULL composite key")
			}
		}
		mark := len(e.fb.events())
		got, err := index.BuildLocalBaseline(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		mismatch := c.Image
		schema := c.Rows.Schema.Wire()
		schema.Fields[0].Name += "_renamed"
		renamed, err := model.FreezeSchema(ctx, schema)
		if err != nil {
			t.Fatal(err)
		}
		mismatch.Table = mismatch.Table.SetSchema(renamed)
		if idx, err := got.CheckImage(ctx, mismatch); err == nil || idx != (model.IndexRef{}) {
			t.Fatal("index replay accepted a supplied schema different from the native metadata", err)
		}
		var manifest storage.IndexManifestRecord
		if err := manifest.UnmarshalVT(got.Manifest); err != nil {
			t.Fatal(err)
		}
		native := int64(0)
		for _, o := range c.Image.Objects {
			if o.Object.Role == catalog.RoleIcebergMetadata {
				meta, err := table.ParseMetadataBytes(o.Bytes)
				if err != nil || meta.CurrentSnapshot() == nil {
					t.Fatalf("fixture missing native snapshot: %v", err)
				}
				native = meta.CurrentSnapshot().SnapshotID
			}
		}
		if native == 0 || manifest.GetSnapshotId() != native || manifest.TableUuid != current.TableID.String() || manifest.ConstraintId != id ||
			manifest.Metadata.Location != head.GetMetadata().Location || got.Index.Manifest.Digest != sha256.Sum256(got.Manifest) ||
			!e.scope.MatchesTableObject(got.Index.Manifest.Location, head.GetName(), catalog.RoleIndexManifest, id) {
			t.Fatal("manifest is not bound to the exact native selection, constraint and output location")
		}
		if projection {
			if idx, err := got.CheckImage(ctx, c.Image); err != nil || idx != got.Index || len(manifest.Runs) != 1 {
				t.Fatal("read-only image did not reproduce its populated baseline", err)
			}
		} else if profile != "self-update" {
			if len(manifest.Runs) != 0 || got.Run != (model.ObjectRef{}) || got.RunBytes != nil {
				t.Fatal("native scan without a complete non-NULL key fabricated an index run")
			}
			tight := args
			tight.ManifestBytes, tight.RunBuffer = len(got.Manifest)-1, make([]byte, 1)
			if out, err := index.BuildLocalBaseline(ctx, tight); out != nil || fakeTypeOf(err) != errors.TypeResourceExhausted {
				t.Fatalf("%s: undersized zero-run manifest budget: candidate %t, err %v", profile, out != nil, err)
			}
			tight.ManifestBytes++
			out, err := index.BuildLocalBaseline(ctx, tight)
			if err != nil || out == nil || out.Index != got.Index || !bytes.Equal(out.Manifest, got.Manifest) ||
				out.Run != (model.ObjectRef{}) || out.RunBytes != nil || len(out.Files()) != 1 {
				t.Fatalf("%s: exact zero-run manifest budget did not reproduce the manifest-only baseline: %v", profile, err)
			}
		} else {
			if len(manifest.Runs) != 1 || got.Run.Digest != sha256.Sum256(got.RunBytes) ||
				!e.scope.MatchesTableObject(got.Run.Location, head.GetName(), catalog.RoleIndexRun, id) {
				t.Fatal("wrong run reference for native FK")
			}
			checkNativeIndexCount(t, got.RunBytes, 1, 2)
			bare := manifest.CloneVT()
			bare.Runs = nil
			tight := args
			tight.ManifestBytes = bare.SizeVT() - 1
			original := bytes.Repeat([]byte{0xa5}, len(args.RunBuffer))
			tight.RunBuffer = slices.Clone(original)
			if out, err := index.BuildLocalBaseline(ctx, tight); out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED ||
				!bytes.Equal(original, tight.RunBuffer) {
				t.Fatal("oversized manifest header produced a baseline or modified run scratch", err)
			}
			tight.ManifestBytes = len(got.Manifest) - 1
			if out, err := index.BuildLocalBaseline(ctx, tight); out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
				t.Fatal("manifest bound omitted its run descriptor", err)
			}
			tight.ManifestBytes++
			if out, err := index.BuildLocalBaseline(ctx, tight); err != nil || out == nil || !bytes.Equal(out.Manifest, got.Manifest) {
				t.Fatal("exact manifest budget failed to reproduce the baseline", err)
			}
			short := args
			short.Rows = 1
			short.Image.Objects = slices.Clone(args.Image.Objects)
			for i := range short.Image.Objects {
				o := &short.Image.Objects[i]
				if o.Object.Role == catalog.RoleData {
					o.Bytes = make([]byte, len(o.Bytes))
					o.Object.Ref.Digest = sha256.Sum256(o.Bytes)
				}
			}
			if out, err := index.BuildLocalBaseline(ctx, short); fakeTypeOf(err) != errors.TypeResourceExhausted || out != nil {
				t.Fatal("row bound did not refuse before decoding invalid native rows", err)
			}
			short.Rows++
			if out, err := index.BuildLocalBaseline(ctx, short); err == nil || fakeTypeOf(err) == errors.TypeResourceExhausted || out != nil {
				t.Fatal("exact row bound did not check native data", err)
			}
		}
		bad := args
		bad.Image.Objects = slices.Clone(args.Image.Objects)
		bad.Image.Objects[0].Bytes = nil
		if out, err := index.BuildLocalBaseline(ctx, bad); err == nil || out != nil {
			t.Fatal("damaged native object yielded an index")
		}
		if len(e.fb.events()) != mark {
			t.Fatal("local baseline touched Blob storage")
		}
		read := index.BaselineRead{Store: p.s, Tables: m, Snapshot: pin.Snapshot, Record: key, Credential: pin.Credential,
			Deadline: pin.Deadline, CloseTimeout: time.Second}
		want := got.Index
		got.Index = model.IndexRef{}
		if idx, err := got.Recheck(ctx, read); err != nil || idx != want {
			t.Fatalf("%s: selected row replay did not recover original descriptor: %v", profile, err)
		}
		wrong := read
		wrong.Record = model.NewObjectKey(key.Location(), sha256.Sum256([]byte("another record")))
		if idx, err := got.Recheck(ctx, wrong); err == nil || idx != (model.IndexRef{}) {
			t.Fatal("baseline replay accepted another record", err)
		}
		if profile == "self-update" {
			forged := args
			table := args.Image.Table.Mutable()
			for i, constraint := range table.Constraints {
				if constraint.ID() == id {
					wire := constraint.Wire()
					wire.GetForeignKey().ChildFieldIds = []int32{1}
					table.Constraints[i], err = model.FreezeConstraint(ctx, wire)
					if err != nil {
						t.Fatal(err)
					}
				}
			}
			forged.Image.Table, forged.Keys, forged.RunBuffer = table.Immutable(), 2, make([]byte, len(args.RunBuffer))
			local, err := index.BuildLocalBaseline(ctx, forged)
			if err != nil {
				t.Fatal("negative control needs a valid index for a different local constraint", err)
			}
			if idx, err := local.Recheck(ctx, read); err == nil || idx != (model.IndexRef{}) {
				t.Fatal("catalog replay accepted a local substitution of the FK fields")
			}
			got.RunBytes[0] ^= 1
		} else {
			got.Manifest[0] ^= 1
		}
		if idx, err := got.Recheck(ctx, read); err == nil || idx != (model.IndexRef{}) {
			t.Fatal("catalog replay accepted changed local bytes")
		}
		if profile == "self-update" {
			got.RunBytes[0] ^= 1
		} else {
			got.Manifest[0] ^= 1
		}
		got.Index = want
		cfg := index.NewArgs{Catalog: p.s, Tables: m, Store: store, Cache: files, CodecVersion: 1,
			MaximumRuns: 1, KeyBytes: int64(args.KeyBytes), RunBytes: int64(len(args.RunBuffer))}
		builder, err := index.New(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		untrusted := head.Mutable()
		untrusted.Constraints, untrusted.Indexes = nil, nil
		untrusted.Metadata.Size = current.Metadata.Size
		if untrusted.Metadata.Size <= 0 {
			t.Fatal("expected a known native metadata length")
		}
		build := index.BuildAtArgs{Read: tableio.MetadataRead{Table: untrusted.Immutable(), Snapshot: pin.Snapshot, Record: key,
			Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}, Constraint: args.Constraint,
			Attempt: args.Attempt, ManifestID: args.ManifestID, RunID: args.RunID, Rows: args.Rows, Keys: args.Keys,
			ManifestBytes: args.ManifestBytes, RunBuffer: make([]byte, len(args.RunBuffer))}
		if profile == "self-update" {
			short := build
			short.Rows = 1
			if out, err := builder.BuildAt(ctx, short); out != nil || fakeTypeOf(err) != errors.TypeResourceExhausted ||
				len(ggRegistry(t, e).Registrations) != 0 {
				t.Fatal("undersized protected build retained a candidate or registration", err)
			}
		}
		built, err := builder.BuildAt(ctx, build)
		if err != nil || built == nil || built.Index != want || built.Run != got.Run ||
			!bytes.Equal(built.Manifest, got.Manifest) || !bytes.Equal(built.RunBytes, got.RunBytes) {
			t.Fatal("protected build did not reproduce independently captured image", err)
		}
		mark = len(e.fb.events())
		checkLocalIndexCounts(t, built, profile)
		if len(e.fb.events()) != mark {
			t.Fatal("local count used storage")
		}
		for _, file := range built.Files() {
			rel, err := genesisRel(e.genesis.Scope, file.Ref.Location)
			if err != nil {
				t.Fatal(err)
			}

			if _, exists := e.fb.object(rel); exists {
				t.Fatal("protected local build stored an undeclared file")
			}
		}
		badHead := build
		wrongSize := untrusted.Metadata
		wrongSize.Size = -1
		badHead.Read.Table = head.SetMetadata(wrongSize)
		mark = len(e.fb.events())
		if out, err := builder.BuildAt(ctx, badHead); out != nil || fakeTypeOf(err) != errors.TypeInvalidArgument || len(e.fb.events()) != mark {
			t.Fatal("negative metadata length reached storage or produced a baseline", err)
		}
		wrongSize = untrusted.Metadata
		wrongSize.Size++
		badHead.Read.Table = head.SetMetadata(wrongSize)
		if out, err := builder.BuildAt(ctx, badHead); out != nil || fakeTypeOf(err) != errors.TypePreconditionFailed {
			t.Fatal("protected build did not reject incorrect metadata length", err)
		}
		ref := head.GetMetadata()
		ref.Digest[0] ^= 1
		badHead.Read.Table = head.SetMetadata(ref)
		if out, err := builder.BuildAt(ctx, badHead); out != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
			t.Fatal("protected build used a substituted table head", err)
		}
		e.access.policy.revoke(pin.Principal)
		if out, err := builder.BuildAt(ctx, build); out != nil || fakeTypeOf(err) != errors.TypeUnauthorized || len(ggRegistry(t, e).Registrations) != 0 {
			t.Fatal("warm protected build returned a result or leaked a registration after revocation", err)
		}
		checkStoredBaseline(t, e, tb, got, cfg, indexSource{profile, append(nativeFiles, current.Metadata), args.Rows, args.Keys})
		if profile == "self-update" {
			args.Constraint, args.Keys = tb.Constraints[0].Id, 2
			base, err := index.BuildLocalBaseline(t.Context(), args)
			if err != nil {
				t.Fatal(err)
			}
			checkPartitionedBaseline(t, e, tb, base, cfg)
		}
	}
}

// checkLocalIndexCounts compares typed local probes with the fixture rows, including a corrupted candidate on a miss.
func checkLocalIndexCounts(t *testing.T, b *index.Baseline, profile string) {
	t.Helper()
	// Clearing the exported view cannot replace the original descriptors or bytes the build owns.
	local := *b
	local.Manifest, local.RunBytes, local.Index, local.Run = nil, nil, model.IndexRef{}, model.ObjectRef{}
	miss := checkIndexCounts(t, profile, func(cells []*pb.Scalar) (uint64, error) {
		return local.CountLocal(t.Context(), cells)
	})
	for _, cell := range remainingIndexKeys(profile, miss[0].Type) {
		if got, err := local.CountLocal(t.Context(), []*pb.Scalar{cell}); err != nil || got != 1 {
			t.Fatalf("%s: local fixture key %v count %d, want 1, error %v", profile, cell, got, err)
		}
	}
	for _, f := range b.Files() {
		f.Bytes[0] ^= 1
		got, err := local.CountLocal(t.Context(), miss)
		f.Bytes[0] ^= 1
		if got != 0 || fakeTypeOf(err) != errors.TypeIndexUnavailable {
			t.Fatal("changed original file reported absence", err)
		}
	}
}

// remainingIndexKeys returns the other non-NULL keys present once in the read-only projection fixtures.
// Decimal coefficients use the current scale of four even for the row stored before promotion.
func remainingIndexKeys(profile string, typ *pb.DataType) []*pb.Scalar {
	switch profile {
	case "decimal-read":
		return []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Decimal{Decimal: "-10001"}}, {Type: typ, Value: &pb.Scalar_Decimal{Decimal: "123400"}}}
	case "fixed-read":
		return []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: make([]byte, 16)}}}
	}
	return nil
}

// checkIndexCounts compares typed probes with the fixture's native rows, including omitted NULL keys and exact
// decimal and binary type declarations. It returns a valid absent tuple for fault cases.
func checkIndexCounts(t *testing.T, profile string, lookup func([]*pb.Scalar) (uint64, error)) []*pb.Scalar {
	t.Helper()
	long := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	n := func(v int64) *pb.Scalar { return &pb.Scalar{Type: long, Value: &pb.Scalar_Integer{Integer: v}} }
	null := &pb.Scalar{Type: long, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
	hit, miss := []*pb.Scalar{n(1)}, []*pb.Scalar{n(2)}
	var count uint64
	if profile == "self-update" {
		count = 2
	} else if profile == "one-sibling" {
		hit, miss = append(hit, null), append(miss, n(1))
	} else if profile == "decimal-read" {
		typ := &pb.DataType{Kind: &pb.DataType_Decimal{Decimal: &pb.DecimalType{Precision: 38, Scale: 4}}}
		decimal := func(v string) *pb.Scalar { return &pb.Scalar{Type: typ, Value: &pb.Scalar_Decimal{Decimal: v}} }
		hit[0], miss[0], count = decimal("-99999999999999999999999999999999999999"), decimal("-99999999999999999999999999999999999998"), 1
	} else if profile == "fixed-read" {
		typ := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 16}}
		fixed := func(v string) *pb.Scalar { return &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte(v)}} }
		hit[0], miss[0], count = fixed("\xff\x00abcdefghijklmn"), fixed("\xff\x00abcdefghijklmM"), 1
	}
	wrong := slices.Clone(miss)
	switch profile {
	case "decimal-read":
		wrong[0] = miss[0].CloneVT()
		wrong[0].Type.GetDecimal().Scale--
	case "fixed-read":
		wrong[0] = &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}},
			Value: &pb.Scalar_Binary{Binary: miss[0].GetBinary()}}
	default:
		wrong[0] = &pb.Scalar{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT32}},
			Value: &pb.Scalar_Integer{Integer: 2}}
	}
	tests := []struct {
		name    string
		cells   []*pb.Scalar
		want    uint64
		wantErr bool
	}{
		{"Success: count at fixture key", hit, count, false},
		{"Success: absent tuple", miss, 0, false},
		{"Error: wrong probe type even for a missing key", wrong, 0, true},
	}
	for _, test := range tests {
		got, err := lookup(test.cells)
		if got != test.want || (err != nil) != test.wantErr {
			t.Fatalf("%s: count %d err %v", test.name, got, err)
		}
	}
	if profile == "decimal-read" || profile == "fixed-read" {
		null := &pb.Scalar{Type: hit[0].Type, Value: &pb.Scalar_Null{Null: &pb.Null{}}}
		if got, err := lookup([]*pb.Scalar{null}); err != nil || got != 0 {
			t.Fatalf("%s: optional typed NULL count %d, error %v", profile, got, err)
		}
	}
	return miss
}

// indexSource identifies the native writer fixture and its independent recovery inventory.
type indexSource struct {
	profile    string
	files      []model.ObjectRef
	rows, keys int
}

// checkColdIndex copies the selected catalog, native writer files and built index to an independent fake backend.
// A readable head does not imply its run survived. A missing or substituted manifest must fail before reading the run.
func checkColdIndex(t *testing.T, e *ggEnv, read tableio.MetadataRead, native []model.ObjectRef, b *index.Baseline) {
	t.Helper()
	ctx := t.Context()
	for _, test := range []struct {
		name          string
		omit, replace catalog.ObjectRole
	}{
		{name: "Success: recovered descriptor and run match the build"},
		{name: "Error: missing index manifest", omit: catalog.RoleIndexManifest},
		{name: "Error: same-length replacement index manifest", replace: catalog.RoleIndexManifest},
		{name: "Error: missing index run", omit: catalog.RoleIndexRun},
		{name: "Error: same-length replacement index run", replace: catalog.RoleIndexRun},
	} {
		dst := coldRecoveryCatalog(t, e)
		for _, ref := range native {
			rel := e.rel(ref.Location)
			obj, ok := e.fb.object(rel)
			if !ok || int64(len(obj.Data)) != ref.Size || sha256.Sum256(obj.Data) != ref.Digest {
				t.Fatalf("%s: missing or changed source %s", test.name, rel)
			}
			dst.seed(rel, obj.Data)
		}
		expected := map[catalog.ObjectRole]model.ObjectRef{}
		for _, f := range b.Files() {
			expected[f.File.Role] = f.Ref
			if f.File.Role == test.omit {
				continue
			}
			data := f.Bytes
			if f.File.Role == test.replace {
				data = bytes.Clone(data)
				data[len(data)-1] ^= 1
			}
			dst.seed(e.rel(f.Ref.Location), data)
		}
		client := dst.client("cold-index", 1)
		meta, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{Scope: e.scope, Clock: rcClock, Signatures: e.sigs, Get: client.Get})
		if err != nil {
			t.Fatal(err)
		}
		head, err := meta.Current(ctx)
		if err != nil || head.Snapshot.GetID() != read.Snapshot || head.Pointer.Snapshot.Digest != read.Record.Digest() {
			t.Fatalf("%s: did not recover selected head: %v", test.name, err)
		}
		resolver, err := tableio.NewClosureResolver(ctx, client, e.scope)
		if err != nil {
			t.Fatal(err)
		}
		refs, err := resolver.Resolve(ctx, catalog.ClosureArgs{Snapshot: head.Snapshot, Tables: immutable.NewSlice([]model.TableID{read.Table.GetID()})})
		wantRun := 1
		if test.omit == catalog.RoleIndexManifest || test.replace == catalog.RoleIndexManifest {
			wantRun = 0
		}
		if len(dst.journal(fakeSent, dst.on(fakeGet, e.rel(b.Run.Location)))) != wantRun ||
			len(dst.journal(fakeSent, dst.on(fakeGet, e.rel(b.Index.Manifest.Location)))) != 1 ||
			len(dst.journal(fakeSent, func(r fakeRequest) bool { return r.Op != fakeGet })) != 0 {
			t.Fatalf("%s: unexpected inspection I/O", test.name)
		}
		if test.omit != 0 || test.replace != 0 {
			if fakeTypeOf(err) != errors.TypeIndexUnavailable || refs.Len() != 0 {
				t.Fatalf("%s: returned %d refs, %v", test.name, refs.Len(), err)
			}
			continue
		}
		if err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		for _, obj := range refs.All() {
			if obj.Role != catalog.RoleIndexManifest && obj.Role != catalog.RoleIndexRun {
				continue
			}
			if want, ok := expected[obj.Role]; !ok || obj.Ref != want {
				t.Fatalf("%s: wrong recovered index object %v", test.name, obj)
			}
			delete(expected, obj.Role)
		}
		if len(expected) != 0 {
			t.Fatalf("%s: incomplete index inventory", test.name)
		}
	}
}

// checkStoredBaseline installs exact index files in a fixture record, checks their independently scanned counts
// and refuses a grant withdrawal, a false-empty manifest, a substituted key range and a run with the wrong count.
// At the 4096-tuple limit a batch retains caller order and a malformed final tuple yields no prefix.
// One extra valid tuple is refused before any storage request.
// A supplied metadata length must match the stored bytes even though the catalog does not persist it.
func checkStoredBaseline(t *testing.T, e *ggEnv, tb *storage.CatalogTable, b *index.Baseline, cfg index.NewArgs, src indexSource) {
	t.Helper()
	profile := src.profile
	m := cfg.Tables
	var manifest catalog.IndexPayload
	for _, file := range b.Files() {
		rel, err := genesisRel(e.genesis.Scope, file.Ref.Location)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(rel, file.Bytes)
		if file.File.Role == catalog.RoleIndexManifest {
			manifest = file
		}
	}
	install := func(ref model.ObjectRef) (catalog.PinArgs, index.StoredCheck) {
		tb.ConstraintIndexes = []*storage.IndexDescriptor{{ConstraintId: manifest.File.Constraint, ManifestLocation: ref.Location, ManifestSha256: codecHex(ref.Digest)}}
		point := e.publish(e.fb.clock.Now(), tb)
		e.fb.seed(point.Rel, point.Raw)
		p := attachTableResolver(t, e)
		v, err := p.s.Current(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		table, ok := v.Snapshot.GetTables().Get(manifest.File.Table)
		if !ok {
			t.Fatal("missing stored baseline table")
		}
		pin := e.cursor(len(e.ids)-1, table.GetID())
		selection := tableio.MetadataRead{Table: table, Snapshot: pin.Snapshot, Record: model.NewObjectKey(v.Pointer.Snapshot.Location, v.Pointer.Snapshot.Digest),
			Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
		return pin, index.StoredCheck{Store: p.s, Tables: m, Read: selection, Constraint: manifest.File.Constraint,
			Rows: src.rows, Keys: src.keys, KeyBytes: int(cfg.KeyBytes), RunBuffer: make([]byte, sizes.KiB*8)}
	}
	pin, check := install(manifest.Ref)
	if profile == "self-update" {
		checkColdIndex(t, e, check.Read, src.files, b)
	}
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	untrusted := check.Read.Table.Mutable()
	untrusted.Indexes, untrusted.Constraints = nil, nil
	check.Read.Table = untrusted.Immutable()
	cfg.Catalog = check.Store
	manager, err := index.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	verify := index.VerifyArgs{Read: check.Read, Index: b.Index, Rows: check.Rows, Keys: check.Keys, RunBuffer: check.RunBuffer}
	invalid := verify
	ref := invalid.Read.Table.GetMetadata()
	ref.Size = -1
	invalid.Read.Table = invalid.Read.Table.SetMetadata(ref)
	markInvalid := len(e.fb.events())
	if err := manager.Verify(ctx, invalid); fakeTypeOf(err) != errors.TypeInvalidArgument || len(e.fb.events()) != markInvalid {
		t.Fatal("negative metadata length did not refuse verification before storage", err)
	}
	beforeVerify := ggRegistry(t, e).Revision
	if err := manager.Verify(ctx, verify); err != nil {
		t.Fatal("expected descriptor differs from independently scanned baseline", err)
	}
	scanRevisions := ggRegistry(t, e).Revision - beforeVerify
	var tuples [][]*pb.Scalar
	var counts []uint64
	miss := checkIndexCounts(t, profile, func(cells []*pb.Scalar) (uint64, error) {
		n, err := manager.CountAt(ctx, verify, cells)
		if err == nil {
			tuples, counts = append(tuples, cells), append(counts, n)
		}
		return n, err
	})
	const repeats = 1024
	batch := slices.Repeat([][]*pb.Scalar{tuples[1], tuples[0], tuples[0], tuples[1]}, repeats)
	wantCounts := slices.Repeat([]uint64{counts[1], counts[0], counts[0], counts[1]}, repeats)
	for i, cell := range remainingIndexKeys(profile, miss[0].Type) {
		batch[i], wantCounts[i] = []*pb.Scalar{cell}, 1
	}
	beforeBatch := ggRegistry(t, e).Revision
	if got, err := manager.CountsAt(ctx, verify, batch); err != nil || !slices.Equal(got, wantCounts) {
		t.Fatalf("incorrect counts at tuple limit: got %d counts, error %v", len(got), err)
	}
	if delta := ggRegistry(t, e).Revision - beforeBatch; scanRevisions == 0 || delta != scanRevisions {
		t.Fatalf("batch used %d registration revisions, one protected verification used %d", delta, scanRevisions)
	}
	mark := len(e.fb.events())
	if got, err := manager.CountsAt(ctx, verify, append(batch, tuples[0])); fakeTypeOf(err) != errors.TypeResourceExhausted ||
		got != nil || len(e.fb.events()) != mark {
		t.Fatalf("oversized count batch produced counts or touched storage: %d, %v", len(got), err)
	}
	batch[len(batch)-1] = nil
	if got, err := manager.CountsAt(ctx, verify, batch); fakeTypeOf(err) != errors.TypeInvalidArgument || got != nil {
		t.Fatalf("malformed final tuple: got %d counts, error %v", len(got), err)
	}
	if b.RunBytes != nil {
		head := check.Read.Table.GetMetadata()
		rel, err := genesisRel(e.genesis.Scope, head.Location)
		if err != nil {
			t.Fatal(err)
		}
		stored, ok := e.fb.object(rel)
		if !ok || len(stored.Data) == 0 {
			t.Fatal("missing metadata fixture")
		}
		head.Size = int64(len(stored.Data))
		tests := []struct {
			name string
			edit func(*index.NewArgs, *index.VerifyArgs)
			want errors.Type
		}{
			{"Success: observed table metadata length", func(_ *index.NewArgs, a *index.VerifyArgs) {
				a.Read.Table = a.Read.Table.SetMetadata(head)
			}, 0},
			{"Error: incorrect table metadata length", func(_ *index.NewArgs, a *index.VerifyArgs) {
				ref := head
				ref.Size++
				a.Read.Table = a.Read.Table.SetMetadata(ref)
			}, errors.TypePreconditionFailed},
			{"Success: persisted descriptor without enrichment", func(_ *index.NewArgs, a *index.VerifyArgs) {
				a.Index.CodecVersion, a.Index.Definition, a.Index.Manifest.Size = 0, model.Digest{}, 0
			}, 0},
			{"Error: different expected manifest", func(_ *index.NewArgs, a *index.VerifyArgs) { a.Index.Manifest.Digest[0] ^= 1 }, errors.TypeIndexUnavailable},
			{"Error: different enriched definition", func(_ *index.NewArgs, a *index.VerifyArgs) { a.Index.Definition[0] ^= 1 }, errors.TypeIndexUnavailable},
			{"Error: different enriched size", func(_ *index.NewArgs, a *index.VerifyArgs) { a.Index.Manifest.Size++ }, errors.TypeIndexUnavailable},
			{"Error: configured key limit short", func(c *index.NewArgs, _ *index.VerifyArgs) { c.KeyBytes-- }, errors.TypeResourceExhausted},
			{"Error: configured run limit short despite caller scratch", func(c *index.NewArgs, _ *index.VerifyArgs) { c.RunBytes = b.Run.Size - 1 }, errors.TypeResourceExhausted},
		}
		for _, test := range tests {
			c, a := cfg, verify
			test.edit(&c, &a)
			v, err := index.New(ctx, c)
			if err != nil {
				t.Fatal(test.name, err)
			}
			if err := v.Verify(ctx, a); (err != nil) != (test.want != 0) || err != nil && fakeTypeOf(err) != test.want {
				t.Fatal(test.name, err)
			}
		}
	}
	e.access.policy.revoke(pin.Principal)
	if n, err := manager.CountAt(ctx, verify, miss); n != 0 || fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatal("protected miss returned after grant withdrawal", n, err)
	}
	if err := manager.Verify(ctx, verify); fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatal("cached index bytes substituted for read access", err)
	}
	if profile != "self-update" {
		return
	}
	var forged storage.IndexManifestRecord
	if err := forged.UnmarshalVT(manifest.Bytes); err != nil {
		t.Fatal(err)
	}
	forged.Runs = nil
	raw, err := forged.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	f := manifest.File
	attempt, err := e.scope.IcebergAttempt(t.Context(), model.NewAttemptKey(model.TransactionID(sha([]byte("forged index fixture"))), 1))
	if err != nil {
		t.Fatal(err)
	}
	put := func(role catalog.ObjectRole, data []byte) model.ObjectRef {
		f.ID, f.Role = uuid.New(), role
		loc, err := attempt.IndexOutput(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		rel, err := genesisRel(e.genesis.Scope, loc)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(rel, data)
		return model.ObjectRef{Location: loc, Digest: sha256.Sum256(data), Size: int64(len(data))}
	}
	falseEmpty := put(catalog.RoleIndexManifest, raw)
	pin, check = install(falseEmpty)
	ctx = auth.WithPrincipal(t.Context(), pin.Principal)
	for _, id := range []string{"display-name", uuid.Nil().String(), "{" + check.Constraint + "}"} {
		mark := len(e.fb.events())
		image, err := m.ReadFlatIndex(ctx, check.Store, check.Read, id, 1)
		if fakeTypeOf(err) != errors.TypeInvalidArgument || len(e.fb.events()) != mark ||
			image.Rows.Batch != (model.Batch{}) || image.Manifest != nil || image.Run != nil {
			t.Fatalf("invalid constraint selector %q: got %v and %d Blob calls", id, err, len(e.fb.events())-mark)
		}
	}
	if image, err := m.ReadFlatIndex(ctx, check.Store, check.Read, check.Constraint, 1); err != nil || image.Rows.Batch.NumRows() != 2 || image.Run != nil {
		t.Fatal("negative control needs an authenticated nonempty table and bound zero-run manifest", err)
	}
	if err := index.CheckStored(ctx, check); fakeTypeOf(err) != errors.TypeIndexUnavailable {
		t.Fatal("bound zero-run manifest substituted for full native row coverage", err)
	}
	cfg.Catalog = check.Store
	reader, err := index.New(ctx, cfg)
	if err != nil {
		t.Fatal(err)
	}
	bad := verify
	bad.Read, bad.Index.Manifest = check.Read, falseEmpty
	if n, err := reader.CountAt(ctx, bad, miss); n != 0 || fakeTypeOf(err) != errors.TypeIndexUnavailable {
		t.Fatal("an absent tuple hid a hash-valid false-empty manifest", n, err)
	}
	forged.Reset()
	if err := forged.UnmarshalVT(manifest.Bytes); err != nil {
		t.Fatal(err)
	}
	run := forged.Runs[0]
	originalMin, originalMax := run.MinimumKey, run.MaximumKey
	run.MinimumKey = binary.BigEndian.AppendUint64([]byte{1, 3}, 2)
	run.MaximumKey = run.MinimumKey
	raw, err = forged.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	pin, check = install(put(catalog.RoleIndexManifest, raw))
	ctx = auth.WithPrincipal(t.Context(), pin.Principal)
	if image, err := m.ReadFlatIndex(ctx, check.Store, check.Read, check.Constraint, b.Run.Size-1); fakeTypeOf(err) != errors.TypeResourceExhausted ||
		image.Rows.Batch != (model.Batch{}) || image.Manifest != nil || image.Run != nil {
		t.Fatal("oversized stored run returned rows or files", err)
	}
	if image, err := m.ReadFlatIndex(ctx, check.Store, check.Read, check.Constraint, b.Run.Size); err != nil || !bytes.Equal(image.Run, b.RunBytes) {
		t.Fatal("range mismatch control must retain the original correctly bound run", err)
	}
	if err := index.CheckStored(ctx, check); fakeTypeOf(err) != errors.TypeIndexUnavailable {
		t.Fatal("a manifest range excluding the actual referencing key passed coverage", err)
	}
	run.MinimumKey, run.MaximumKey = originalMin, originalMax
	data := nativeCountFile(t, run.MinimumKey, 1)
	checkNativeIndexCount(t, data, 1, 1)
	wrong := put(catalog.RoleIndexRun, data)
	run.Location, run.Sha256, run.ByteLength = wrong.Location, codecHex(wrong.Digest), uint64(wrong.Size)
	raw, err = forged.MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	pin, check = install(put(catalog.RoleIndexManifest, raw))
	ctx = auth.WithPrincipal(t.Context(), pin.Principal)
	if image, err := m.ReadFlatIndex(ctx, check.Store, check.Read, check.Constraint, wrong.Size); err != nil || !bytes.Equal(image.Run, data) {
		t.Fatal("wrong multiplicity fixture failed byte or binding verification", err)
	}
	if err := index.CheckStored(ctx, check); fakeTypeOf(err) != errors.TypeIndexUnavailable {
		t.Fatal("one matching key with a count of one substituted for both references", err)
	}
}

// nativeCountFile writes one SET using a native Pebble file independently of the index package's in-memory writer.
func nativeCountFile(t *testing.T, key []byte, count uint64) []byte {
	t.Helper()
	path := filepath.Join(t.TempDir(), "one.sst")
	dest, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	writer := sstable.NewWriter(dest, sstable.WriterOptions{FilterPolicy: bloom.FilterPolicy(10), FilterType: sstable.TableFilter})
	var one [8]byte
	binary.BigEndian.PutUint64(one[:], count)
	if err := errors.Join(writer.Set(key, one[:]), writer.Close()); err != nil {
		t.Fatal(err)
	}
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return data
}

// checkPartitionedBaseline installs native single-key runs for the same selected two-row primary key. It checks
// reversed file order, agreeing overlaps, per-call limits, coverage refusal before reconstruction, and no partial
// counts when a file contradicts the scan. A zero SET for a live key invalidates a baseline whether it precedes
// or follows the matching count; baseline verification does not interpret it as a delta tombstone.
// Exchanging just the declared ranges keeps total coverage and multiplicities but binds each file to the wrong key.
func checkPartitionedBaseline(t *testing.T, e *ggEnv, tb *storage.CatalogTable, b *index.Baseline, cfg index.NewArgs) {
	t.Helper()
	var manifest storage.IndexManifestRecord
	if err := manifest.UnmarshalVT(b.Manifest); err != nil || len(manifest.Runs) != 1 || manifest.Runs[0].Entries != 2 {
		t.Fatal("expected a two-key native PK baseline", err)
	}
	original := manifest.Runs[0]
	f := b.Files()[0].File
	attempt, err := e.scope.IcebergAttempt(t.Context(), model.NewAttemptKey(model.TransactionID(sha([]byte("partitioned baseline"))), 1))
	if err != nil {
		t.Fatal(err)
	}
	put := func(role catalog.ObjectRole, data []byte) model.ObjectRef {
		f.ID, f.Role = uuid.New(), role
		loc, err := attempt.IndexOutput(t.Context(), f)
		if err != nil {
			t.Fatal(err)
		}
		e.fb.seed(e.rel(loc), data)
		return model.ObjectRef{Location: loc, Digest: sha256.Sum256(data), Size: int64(len(data))}
	}
	part := func(key []byte, n uint64) *storage.IndexRun {
		ref := put(catalog.RoleIndexRun, nativeCountFile(t, key, n))
		return &storage.IndexRun{Location: ref.Location, Sha256: codecHex(ref.Digest), ByteLength: uint64(ref.Size),
			Entries: 1, MinimumKey: key, MaximumKey: key}
	}
	lo, hi := original.MinimumKey, original.MaximumKey
	left, right := part(lo, 1), part(hi, 1)
	leftAsHigh, rightAsLow := left.CloneVT(), right.CloneVT()
	leftAsHigh.MinimumKey, leftAsHigh.MaximumKey = hi, hi
	rightAsLow.MinimumKey, rightAsLow.MaximumKey = lo, lo
	full := original.CloneVT()
	full.Location = put(catalog.RoleIndexRun, b.RunBytes).Location
	for _, test := range []struct {
		name string
		runs []*storage.IndexRun
		max  int
		cut  int64
		want errors.Type
	}{
		{"Success: reversed disjoint runs at exact byte ceiling", []*storage.IndexRun{right, left}, 2, 0, 0},
		{"Error: both ranges covered by the opposite files", []*storage.IndexRun{rightAsLow, leftAsHigh}, 2, 0, errors.TypeIndexUnavailable},
		{"Success: redundant current count at a distinct location", []*storage.IndexRun{right, left, part(hi, 1)}, 3, 0, 0},
		{"Success: nested low singleton does not truncate the covering range", []*storage.IndexRun{full, left}, 2, 0, 0},
		{"Error: older zero masked by the live count", []*storage.IndexRun{part(hi, 0), left, right}, 3, 0, errors.TypeIndexUnavailable},
		{"Error: newer zero masks the live count", []*storage.IndexRun{right, left, part(hi, 0)}, 3, 0, errors.TypeIndexUnavailable},
		{"Error: older count contradicts scan despite current replacement", []*storage.IndexRun{part(hi, 2), left, right}, 3, 0, errors.TypeIndexUnavailable},
		{"Error: one missing range", []*storage.IndexRun{right}, 2, 0, errors.TypeIndexUnavailable},
		{"Error: repeated range omits the high key", []*storage.IndexRun{left, part(lo, 1)}, 2, 0, errors.TypeIndexUnavailable},
		{"Error: wrong absolute count in other range", []*storage.IndexRun{left, part(hi, 2)}, 2, 0, errors.TypeIndexUnavailable},
		{"Error: configured single-run limit", []*storage.IndexRun{right, left}, 1, 0, errors.TypeIndexUnavailable},
		{"Error: combined run bytes one over ceiling", []*storage.IndexRun{right, left}, 2, 1, errors.TypeResourceExhausted},
	} {
		manifest.Runs = test.runs
		raw, err := manifest.MarshalVT()
		if err != nil {
			t.Fatal(err)
		}
		ref := put(catalog.RoleIndexManifest, raw)
		tb.ConstraintIndexes = []*storage.IndexDescriptor{{ConstraintId: f.Constraint, ManifestLocation: ref.Location, ManifestSha256: codecHex(ref.Digest)}}
		point := e.publish(e.fb.clock.Now(), tb)
		e.fb.seed(point.Rel, point.Raw)
		cfg.Catalog = attachTableResolver(t, e).s
		view, err := cfg.Catalog.Current(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		table, ok := view.Snapshot.GetTables().Get(f.Table)
		if !ok {
			t.Fatal("missing table")
		}
		pin := e.cursor(len(e.ids)-1, table.GetID())
		ctx := auth.WithPrincipal(t.Context(), pin.Principal)
		cfg.MaximumRuns, cfg.RunBytes = test.max, -test.cut
		var largest uint64
		for _, run := range test.runs {
			cfg.RunBytes += int64(run.ByteLength)
			largest = max(largest, run.ByteLength)
		}
		manager, err := index.New(ctx, cfg)
		if err != nil {
			t.Fatal(err)
		}
		a := index.VerifyArgs{Read: tableio.MetadataRead{Table: table, Snapshot: pin.Snapshot, Credential: pin.Credential,
			Record: model.NewObjectKey(view.Pointer.Snapshot.Location, view.Pointer.Snapshot.Digest), Deadline: pin.Deadline, CloseTimeout: time.Second},
			Index: model.IndexRef{ConstraintID: f.Constraint, Manifest: ref}, Rows: 2, Keys: 2,
			RunBuffer: make([]byte, largest)}
		var tuples [][]*pb.Scalar
		for _, k := range []int64{2, 0, 1, 2} {
			tuples = append(tuples, []*pb.Scalar{{Type: &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}},
				Value: &pb.Scalar_Integer{Integer: k}}})
		}
		sentinel := bytes.Repeat([]byte{0xa5}, len(a.RunBuffer))
		copy(a.RunBuffer, sentinel)
		got, err := manager.CountsAt(ctx, a, tuples)
		if (err != nil) != (test.want != 0) || err != nil && (fakeTypeOf(err) != test.want || got != nil) ||
			err == nil && !slices.Equal(got, []uint64{1, 0, 1, 1}) {
			t.Fatalf("%s: counts %v, err %v", test.name, got, err)
		}
		if test.name == "Error: repeated range omits the high key" && !bytes.Equal(a.RunBuffer, sentinel) {
			t.Fatal("incomplete coverage reached native run reconstruction")
		}
		if test.runs[0] == rightAsLow && codecHex(sha256.Sum256(a.RunBuffer[:left.ByteLength])) != left.Sha256 {
			t.Fatal("exchanged ranges did not reach reconstruction of the actual low-key run")
		}
		if test.want == 0 {
			if err := manager.Verify(ctx, a); err != nil {
				t.Fatal("covering-run verification without a lookup", err)
			}
			short := a
			short.RunBuffer = a.RunBuffer[:len(a.RunBuffer)-1]
			if err := manager.Verify(ctx, short); fakeTypeOf(err) != errors.TypeResourceExhausted {
				t.Fatal("one file cannot fit reconstruction scratch", err)
			}
			if got, err := manager.CountsAt(ctx, a, append(tuples, nil)); err == nil || got != nil {
				t.Fatal("invalid last tuple returned a partial partitioned result", got, err)
			}
			e.access.policy.revoke(pin.Principal)
			if got, err := manager.CountAt(ctx, a, tuples[1]); fakeTypeOf(err) != errors.TypeUnauthorized || got != 0 {
				t.Fatal("partitioned baseline returned a miss after grant withdrawal", got, err)
			}
		}
	}
}

// checkNativeIndexCount independently scans a finished file expected to contain a single int64 key and count.
func checkNativeIndexCount(t *testing.T, data []byte, key int64, count uint64) {
	t.Helper()
	r, err := sstable.NewReader(vfs.NewMemFile(data), sstable.ReaderOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := r.Close(); err != nil {
			t.Error(err)
		}
	}()
	it, err := r.NewIter(nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer func() {
		if err := it.Close(); err != nil {
			t.Error(err)
		}
	}()
	k, v := it.First()
	want := binary.BigEndian.AppendUint64([]byte{1, 3}, uint64(key))
	if k == nil || !bytes.Equal(k.UserKey, want) || len(v) != 8 || binary.BigEndian.Uint64(v) != count {
		t.Fatalf("native run differs from expected key %d with multiplicity %d", key, count)
	}
	if k, _ := it.Next(); k != nil || it.Error() != nil {
		t.Fatal("invalid native run ending")
	}
}
