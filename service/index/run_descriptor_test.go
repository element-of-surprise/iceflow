package index

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/isset"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// TestIndexSSTableBinding checks ordered key projection and distinguishes cancellation from an unusable index.
// Neither refusal may return a partial binding.
func TestIndexSSTableBinding(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	id := uuid.New().String()
	tid, err := model.ParseTableID(ctx, uuid.New().String())
	if err != nil {
		t.Fatal(err)
	}
	width := &pb.DataType{Kind: &pb.DataType_FixedBytes{FixedBytes: 5}}
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{
		{Id: 1, Name: "payload", Type: width}, {Id: 2, Name: "id", Required: true, Type: keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)},
		{Id: 3, Name: "measurement", Type: keyType(pb.PrimitiveType_PRIMITIVE_TYPE_FLOAT64)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name                string
		fields              []int32
		duplicate, canceled bool
		wantErr             bool
	}{
		{name: "Success: ordered UNIQUE", fields: []int32{2, 1}},
		{name: "Error: no stored constraint", wantErr: true},
		{name: "Error: ambiguous constraint", fields: []int32{2}, duplicate: true, wantErr: true},
		{name: "Error: missing key field", fields: []int32{4}, wantErr: true},
		{name: "Error: unsupported floating key", fields: []int32{3}, wantErr: true},
		{name: "Error: canceled projection", fields: []int32{1}, canceled: true, wantErr: true},
		{name: "Error: canceled empty inventory", canceled: true, wantErr: true},
	} {
		table := model.Table{ID: tid, Schema: sc}
		if test.fields != nil {
			c, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: id, Name: "uk",
				Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: test.fields}}})
			if err != nil {
				t.Fatal(err)
			}
			table.Constraints = []model.Constraint{c}
			if test.duplicate {
				table.Constraints = append(table.Constraints, c)
			}
		}
		call, cancel := context.WithCancel(ctx)
		if test.canceled {
			cancel()
		}
		got, err := catalog.DeriveIndexKey(call, table.Immutable(), id)
		cancel()
		if (err != nil) != test.wantErr {
			t.Fatalf("%s: %v", test.name, err)
		}
		if test.wantErr {
			want := pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE
			if test.canceled {
				want = pb.ErrorKind_ERROR_KIND_CANCELED
			}
			if got != (catalog.IndexKeyBinding{}) || errors.Details(err).GetKind() != want {
				t.Fatalf("%s: partial binding or wrong refusal: %v", test.name, err)
			}
			continue
		}
		k := got.Schema
		if k.NullPolicy != storage.KeyNullPolicy_KEY_NULL_POLICY_OMIT || len(k.Fields) != 2 || k.Fields[0].FieldId != 2 ||
			!k.Fields[0].Required || k.Fields[1].FieldId != 1 || k.Fields[1].Required || !proto.Equal(k.Fields[1].Type, width) {
			t.Fatalf("%s: wrong schema %v", test.name, k)
		}
		k.Fields[1].Type.Kind = nil
		next, err := catalog.DeriveIndexKey(ctx, table.Immutable(), id)
		if err != nil || next.SchemaDigest != got.SchemaDigest || !proto.Equal(next.Schema.Fields[1].Type, width) {
			t.Fatal(test.name, "caller mutation changed next projection", err)
		}
	}
}

// TestIndexSSTableBindingAllocations is serial because AllocsPerRun measures process-wide allocations.
// Unrelated constraint definitions and non-key fields may increase lookup time, but must not each require a wire copy.
func TestIndexSSTableBindingAllocations(t *testing.T) {
	ctx := t.Context()
	wire := &pb.Schema{Fields: []*pb.Field{
		{Id: 7, Name: "n", Type: keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT32)},
	}}
	sc, err := model.FreezeSchema(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	rule := func(name string) model.Constraint {
		t.Helper()
		c, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: uuid.New().String(), Name: name,
			Definition: &pb.Constraint_Unique{Unique: &pb.KeyConstraint{FieldIds: []int32{7}}}})
		if err != nil {
			t.Fatal(err)
		}
		return c
	}
	selected := rule("selected")
	measure := func(schema model.Schema, unrelated int) float64 {
		table := model.Table{ID: model.TableID{1}, Schema: schema}
		for i := range unrelated {
			table.Constraints = append(table.Constraints, rule("other"+strconv.Itoa(i)))
		}
		table.Constraints = append(table.Constraints, selected)
		frozen := table.Immutable()
		return testing.AllocsPerRun(5, func() {
			key, err := catalog.DeriveIndexKey(ctx, frozen, selected.ID())
			if err != nil || len(key.Schema.GetFields()) != 1 || key.Schema.Fields[0].FieldId != 7 {
				t.Fatalf("binding with %d unrelated definitions: %v, %v", unrelated, key.Schema, err)
			}
		})
	}
	single, many := measure(sc, 0), measure(sc, 128)
	if many > single+8 {
		t.Errorf("binding among 128 unrelated definitions used %.0f allocations; one definition used %.0f", many, single)
	}
	fields := make([]*pb.Field, 128)
	for i := range fields {
		fields[i] = &pb.Field{Id: int32(i + 8), Name: "other" + strconv.Itoa(i), Type: wire.Fields[0].Type}
	}
	wire.Fields = append(fields, wire.Fields...)
	wide, err := model.FreezeSchema(ctx, wire)
	if err != nil {
		t.Fatal(err)
	}
	if n := measure(wide, 0); n > single+8 {
		t.Errorf("binding among 128 unrelated fields used %.0f allocations; one field used %.0f", n, single)
	}
}

// TestIndexSSTableDescriptor supplies a locally derived run to the catalog's actual manifest decoder using
// the persisted fixture's independently bound PK schema and definition. Conflicting runtime enrichment returns
// no runs even if the manifest bytes are authentic. This does not store or authorize a run.
func TestIndexSSTableDescriptor(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b, err := os.ReadFile(filepath.Join("..", "catalog", "testdata", "persisted", "v1", "index-manifest.pb"))
	if err != nil {
		t.Fatal(err)
	}
	m := &storage.IndexManifestRecord{}
	if err := proto.Unmarshal(b, m); err != nil {
		t.Fatal(err)
	}
	tid, err := model.ParseTableID(ctx, m.TableUuid)
	if err != nil {
		t.Fatal(err)
	}
	pk, err := model.FreezeConstraint(ctx, &pb.Constraint{Id: m.ConstraintId, Name: "pk",
		Definition: &pb.Constraint_PrimaryKey{PrimaryKey: &pb.KeyConstraint{FieldIds: []int32{1}}}})
	if err != nil {
		t.Fatal(err)
	}
	typ := keyType(pb.PrimitiveType_PRIMITIVE_TYPE_INT64)
	sc, err := model.FreezeSchema(ctx, &pb.Schema{Fields: []*pb.Field{{Id: 1, Name: "id", Type: typ, Required: true}}})
	if err != nil {
		t.Fatal(err)
	}
	tbl := model.Table{Name: model.NewTableName("sales", "example"), ID: tid, Metadata: model.ObjectRef{Location: m.Metadata.Location},
		Schema: sc, Constraints: []model.Constraint{pk}}
	bound, err := catalog.DeriveIndexKey(ctx, tbl.Immutable(), m.ConstraintId)
	if err != nil || hex.EncodeToString(bound.Definition[:]) != m.DefinitionSha256 ||
		hex.EncodeToString(bound.SchemaDigest[:]) != m.KeySchemaSha256 || !proto.Equal(bound.Schema, m.KeySchema) {
		t.Fatalf("derived PK binding differs from the independent persisted fixture: %v", err)
	}
	p, err := bindIndexKey(ctx, sc, bound.Schema, 10)
	if err != nil {
		t.Fatal(err)
	}
	row := func(n int64) *pb.Row {
		return &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Integer{Integer: n}}}}
	}
	first := []*pb.Row{row(2)}
	base, err := p.counts(ctx, first, countLimits{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	counts, err := p.changes(ctx, first, []*pb.Row{row(3)}, countLimits{1, 2})
	if err != nil {
		t.Fatal(err)
	}
	scope := catalog.Scope{Account: "fixture", Container: "warehouse", Prefix: "iceflow"}
	a, err := scope.IcebergAttempt(ctx, model.NewAttemptKey(model.TransactionID(strings.Repeat("c", 64)), 3))
	if err != nil {
		t.Fatal(err)
	}
	f := catalog.IndexFile{Table: tbl.Name, Constraint: m.ConstraintId, ID: uuid.New(), Role: catalog.RoleIndexRun}
	dst := bytes.Repeat([]byte{0xff}, 8*sizes.KiB)
	initial, err := (runTarget{a, f}).describe(ctx, dst, base)
	if err != nil {
		t.Fatal(err)
	}
	initialSum := sha256.Sum256(dst[:initial.ByteLength])
	f.ID = uuid.New()
	run, err := (runTarget{a, f}).describe(ctx, dst, counts)
	if err != nil {
		t.Fatal(err)
	}
	if run.ByteLength >= uint64(len(dst)) || run.Entries != 2 || !scope.MatchesTableObject(run.Location, tbl.Name, catalog.RoleIndexRun, m.ConstraintId) ||
		!bytes.Equal(run.MinimumKey, []byte{1, 3, 0, 0, 0, 0, 0, 0, 0, 2}) || !bytes.Equal(run.MaximumKey, []byte{1, 3, 0, 0, 0, 0, 0, 0, 0, 3}) {
		t.Fatalf("incorrect local run descriptor: %v", run)
	}
	sum := sha256.Sum256(dst[:run.ByteLength])
	if run.Sha256 != hex.EncodeToString(sum[:]) {
		t.Fatal("run descriptor did not hash exactly the completed file")
	}
	f.ID, f.Role = uuid.New(), catalog.RoleIndexManifest
	loc, err := a.IndexOutput(ctx, f)
	if err != nil {
		t.Fatal(err)
	}
	if v, err := (runTarget{a, f}).describe(ctx, dst, counts); err == nil || v != nil {
		t.Fatal("accepted a manifest location for a run")
	}
	m.DataSnapshot = &storage.IndexManifestRecord_SnapshotId{SnapshotId: 7}
	m.Runs = []*storage.IndexRun{initial, run}
	b, err = proto.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	idx := model.IndexRef{ConstraintID: m.ConstraintId, Manifest: model.ObjectRef{Location: loc, Digest: sha256.Sum256(b)}}
	tbl.Indexes = []model.IndexRef{idx}
	var snap isset.Int64
	got, err := catalog.DecodeIndexRuns(ctx, b, tbl.Immutable(), idx, snap.Set(7))
	want := model.ObjectRef{Location: run.Location, Size: int64(run.ByteLength), Digest: sum}
	wantBase := model.ObjectRef{Location: initial.Location, Size: int64(initial.ByteLength), Digest: initialSum}
	if err != nil || len(got) != 2 || got[0] != wantBase || got[1] != want {
		t.Fatalf("bound catalog run refs %v, want %v: %v", got, want, err)
	}
	idx.Manifest.Size, idx.CodecVersion, idx.Definition = int64(len(b)), m.CodecVersion, bound.Definition
	for _, test := range []struct {
		name    string
		edit    func(*model.IndexRef)
		wantErr bool
	}{
		{"Success: matching enrichment", nil, false},
		{"Error: wrong manifest length", func(i *model.IndexRef) { i.Manifest.Size++ }, true},
		{"Error: another key codec", func(i *model.IndexRef) { i.CodecVersion++ }, true},
		{"Error: another definition", func(i *model.IndexRef) { i.Definition[0] ^= 1 }, true},
		{"Error: codec without matching definition", func(i *model.IndexRef) { i.Definition = model.Digest{} }, true},
		{"Error: definition without codec", func(i *model.IndexRef) { i.CodecVersion = 0 }, true},
	} {
		candidate := idx
		if test.edit != nil {
			test.edit(&candidate)
		}
		got, err := catalog.DecodeIndexRuns(ctx, b, tbl.Immutable(), candidate, snap.Set(7))
		if (err != nil) != test.wantErr || test.wantErr && got != nil ||
			!test.wantErr && (len(got) != 2 || got[0] != wantBase || got[1] != want) {
			t.Errorf("%s: got %v, %v", test.name, got, err)
		}
	}
}
