package catalog_test

import (
	"bytes"
	"strings"
	"testing"

	iceberg "github.com/apache/iceberg-go"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"
)

// TestGCFenceIndexHistory keeps the same index and native metadata across two retained snapshots. A historical
// definition incompatible with that index must prevent even an unrelated orphan from being sealed.
func TestGCFenceIndexHistory(t *testing.T) {
	t.Parallel()
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		wantErr bool
	}{
		{"Success: both definitions match the index", false},
		{"Error: historical constraint was deferrable", true},
	} {
		e := newGGEnv(t, ggOptions{})
		b, _ := seedManifestTable(t, e, e.tables.OrdersV1, list.Bytes())
		head := ggTable(e, b)
		id := fixtureUUID(27)
		key := &pb.KeyConstraint{FieldIds: []int32{1}}
		head.Constraints = []*pb.Constraint{{Id: id, Name: "pk", Definition: &pb.Constraint_PrimaryKey{PrimaryKey: key}}}
		def := &storage.ConstraintDefinitionPreimage{FormatVersion: 1, TableUuid: head.TableUuid, ConstraintId: id,
			Definition: &storage.ConstraintDefinitionPreimage_PrimaryKey{PrimaryKey: key}}
		schema := &storage.KeySchema{Fields: []*storage.KeyField{{FieldId: 1, Type: primitive(pb.PrimitiveType_PRIMITIVE_TYPE_INT64), Required: true}},
			Collation: storage.KeyCollation_KEY_COLLATION_BINARY, NullPolicy: storage.KeyNullPolicy_KEY_NULL_POLICY_REJECT, SemanticsVersion: 1}
		dir := strings.TrimSuffix(e.rel(b.Metadata.Location), "metadata/table.metadata.json")
		index := e.genesis.encode(t, dir+"indexes/"+id+"/"+fixtureUUID(28)+".pb", &storage.IndexManifestRecord{
			FormatVersion: 1, TableUuid: head.TableUuid, ConstraintId: id, DefinitionSha256: fixtureHash(t, "constraint_definition", def),
			Metadata: &storage.Ref{Location: head.MetadataLocation, Sha256: head.MetadataSha256}, DataSnapshot: &storage.IndexManifestRecord_SnapshotId{SnapshotId: 7},
			KeySchema: schema, KeySchemaSha256: fixtureHash(t, "key_schema", &storage.KeySchemaPreimage{FormatVersion: 1, KeySchema: schema}),
			CodecVersion: 1, State: storage.IndexManifestState_INDEX_MANIFEST_STATE_COMPLETE,
		}, false)
		e.fb.seed(index.Rel, index.Raw)
		head.ConstraintIndexes = []*storage.IndexDescriptor{{ConstraintId: id, ManifestLocation: index.Location, ManifestSha256: index.Sha256}}
		old := proto.CloneOf(head)
		old.Constraints[0].Deferrable = test.wantErr
		ptr := e.publish(e.fb.clock.Now(), old)
		e.fb.seed(ptr.Rel, ptr.Raw)
		p := attachTableResolver(t, e)
		if _, err := p.s.Current(t.Context()); err != nil {
			t.Fatal(err)
		}
		e.fb.clock.Advance(ggWait)
		ptr = e.publish(e.fb.clock.Now(), head)
		e.fb.seed(ptr.Rel, ptr.Raw)
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice([]model.ObjectRef{e.orphan}))
		if test.wantErr {
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDEX_UNAVAILABLE || fence.ID != "" || len(ggRegistry(t, e).GetSweeps()) != 0 {
				t.Fatalf("%s: fence %v, error %v", test.name, fence, err)
			}
		} else if err != nil || ggCheckSealed(t, e, fence, []model.ObjectRef{e.orphan}) != "" {
			t.Fatalf("%s: unexpected fence %v, error %v", test.name, fence, err)
		}
	}
}

// TestGCFenceResolvedHistory checks the real table resolver at the deletion planning boundary. Old enough to be
// candidates, a current manifest list and one reachable only through history must not be sealed. A corrupt list
// in retained history, a historical name that does not own its metadata, or an exhausted resolution budget must
// prevent even the unrelated orphan from being sealed.
// Once history certainly expires, only its list becomes eligible alongside the orphan. No pass deletes any object.
func TestGCFenceResolvedHistory(t *testing.T) {
	t.Parallel()
	var list bytes.Buffer
	seq := int64(1)
	if err := iceberg.WriteManifestList(2, &list, 7, nil, &seq, 0, nil); err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name     string
		history  []byte
		expire   bool
		option   tableio.ClosureOption
		wantErr  pb.ErrorKind
		misnamed bool
	}{
		{"Success: only orphan sealed beside two reachable manifest lists", list.Bytes(), false, nil, 0, false},
		{"Success: expired historical list collectible but current list retained", list.Bytes(), true, nil, 0, false},
		{"Error: invalid list in retained history prevents seal", []byte("not Avro"), false, nil, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, false},
		{"Error: head closure cannot vouch for the same metadata under a different historical table name", list.Bytes(), false, nil,
			pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA, true},
		{"Error: incomplete reachability cannot authorize deletion", list.Bytes(), false,
			tableio.WithClosureBudget(1, sizes.MiB), pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED, false},
	}
	for _, test := range tests {
		e := newGGEnv(t, ggOptions{})
		old, historical := seedManifestTable(t, e, e.tables.OrdersV1, test.history)
		head, current := seedManifestTable(t, e, old, list.Bytes())
		if test.misnamed {
			old.Metadata = head.Metadata
			old.Table = "archived_orders"
		}
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, old))
		e.fb.seed(ptr.Rel, ptr.Raw)
		var opts []tableio.ClosureOption
		if test.option != nil {
			opts = append(opts, test.option)
		}
		p := attachTableResolver(t, e, opts...)
		v, err := p.s.Current(t.Context())
		if err != nil || v.Snapshot.GetID().String() != e.ids[3] {
			t.Fatalf("%s: observing historical basis: %v, %v", test.name, v.Snapshot.GetID(), err)
		}
		// Expire orphan grace and the windows of the fixture's older synthetic snapshots, then supersede S3.
		e.fb.clock.Advance(ggWait)
		ptr = e.publish(e.fb.clock.Now(), ggTable(e, head))
		e.fb.seed(ptr.Rel, ptr.Raw)
		want := []model.ObjectRef{e.orphan}
		if test.expire {
			v, err := p.s.Current(t.Context())
			if err != nil || v.Snapshot.GetID().String() != e.ids[4] {
				t.Fatalf("%s: observing successor: %v, %v", test.name, v.Snapshot.GetID(), err)
			}
			e.fb.clock.Advance(ggWait)
			want = append(want, historical)
		}
		candidates := []model.ObjectRef{current, historical, e.orphan}
		fence, err := p.s.FenceDeletion(t.Context(), immutable.NewSlice(candidates))
		if test.wantErr != 0 {
			if errors.Details(err).GetKind() != test.wantErr ||
				fence.ID != "" || fence.Objects.Len() != 0 || len(ggRegistry(t, e).GetSweeps()) != 0 {
				t.Fatalf("%s: got fence %v, error %v", test.name, fence, err)
			}
		} else {
			if err != nil {
				t.Fatalf("%s: %v", test.name, err)
			}
			if msg := ggCheckSealed(t, e, fence, want); msg != "" {
				t.Fatalf("%s: %s", test.name, msg)
			}
		}
		if dels := ggDeletes(e); len(dels) != 0 {
			t.Fatalf("%s: planner sent deletes: %v", test.name, dels)
		}
	}
}
