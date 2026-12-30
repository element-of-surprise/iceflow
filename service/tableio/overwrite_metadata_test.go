package tableio

import (
	"bytes"
	"crypto/sha256"
	"strings"
	"testing"

	"github.com/apache/iceberg-go/table"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestBuildOverwriteMetadata checks both local snapshot declarations against the selected parent, including
// their distinct operation kinds and refusals of substitutions of the source reference or target identity.
func TestBuildOverwriteMetadata(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "items", model.TableID{1})
	base := OverwriteMetadataArgs{Scope: catalog.Scope{Account: "fixture", Container: "warehouse"}, Table: tb.Immutable(),
		Parent: files[tb.Metadata.Location], SnapshotID: 251, TimestampMS: 12,
		ManifestList: strings.Replace(tb.Metadata.Location, "table.metadata.json", "snap-next.avro", 1)}
	const invalid, corrupt = pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT, pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA
	deletion := func(value string) func(*OverwriteMetadataArgs) {
		return func(a *OverwriteMetadataArgs) {
			a.Parent = bytes.Replace(a.Parent, []byte(`"snapshots":[`),
				[]byte(`"properties":{"write.metadata.delete-after-commit.enabled":"`+value+`"},"snapshots":[`), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}
	}
	missingParent := func(a *OverwriteMetadataArgs) {
		a.Parent = bytes.Replace(a.Parent, []byte(`"snapshots":[{`), []byte(`"snapshots":[{"parent-snapshot-id":6,`), 1)
		ref := tb.Metadata
		ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
		a.Table = a.Table.SetMetadata(ref)
	}
	for _, test := range []struct {
		name string
		edit func(*OverwriteMetadataArgs)
		want pb.ErrorKind
	}{
		{"Success: overwrite retains parent and binds next sequence", nil, 0},
		{"Success: automatic deletion explicitly disabled", deletion("false"), 0},
		{"Error: automatic deletion enabled", deletion("true"), pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: ambiguous automatic deletion setting", deletion("False"), pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Success: unrelated new ID leaves expired ancestry missing", missingParent, 0},
		{"Error: proposed ID would reconnect the head to its own child", func(a *OverwriteMetadataArgs) {
			missingParent(a)
			a.SnapshotID = 6
		}, invalid},
		{"Success: moving main preserves branch policy and existing tag", func(a *OverwriteMetadataArgs) {
			refs := `"refs":{"main":{"snapshot-id":7,"type":"branch","min-snapshots-to-keep":5,"max-snapshot-age-ms":12000,"max-ref-age-ms":34000},` +
				`"backup":{"snapshot-id":7,"type":"tag","max-ref-age-ms":90000}},"current-snapshot-id":7`
			a.Parent = bytes.Replace(a.Parent, []byte(`"current-snapshot-id":7`), []byte(refs), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}, 0},
		{"Success: authentic parent with unknown length", func(a *OverwriteMetadataArgs) {
			ref := tb.Metadata
			ref.Size = 0
			a.Table = a.Table.SetMetadata(ref)
		}, 0},
		{"Error: selected parent digest differs", func(a *OverwriteMetadataArgs) {
			ref := tb.Metadata
			ref.Digest[0] ^= 1
			a.Table = a.Table.SetMetadata(ref)
		}, corrupt},
		{"Error: appending a snapshot would hide a stale parent log head", func(a *OverwriteMetadataArgs) {
			a.Parent = bytes.Replace(a.Parent, []byte(`"snapshots":[`), []byte(`"snapshot-log":[{"snapshot-id":6,"timestamp-ms":9}],
				"snapshots":[{"snapshot-id":6,"sequence-number":0,"timestamp-ms":9,"manifest-list":"m6"},`), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}, corrupt},
		{"Error: current log head cannot hide an absent earlier snapshot", func(a *OverwriteMetadataArgs) {
			const log = `"snapshot-log":[{"snapshot-id":6,"timestamp-ms":9},{"snapshot-id":7,"timestamp-ms":10}],`
			a.Parent = bytes.Replace(a.Parent, []byte(`"snapshots":[`), []byte(log+`"snapshots":[`), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}, corrupt},
		{"Error: retention would trim the parent's reference to itself", func(a *OverwriteMetadataArgs) {
			previous := `"properties":{"write.metadata.previous-versions-max":"1"},"metadata-log":[{"timestamp-ms":1,"metadata-file":"` + tb.Metadata.Location + `"}],`
			a.Parent = bytes.Replace(a.Parent, []byte(`"snapshots":[`), []byte(previous+`"snapshots":[`), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}, corrupt},
		{"Error: empty alias hides an earlier statistics registry", func(a *OverwriteMetadataArgs) {
			const registry = `"statistics":[{"snapshot-id":7,"statistics-path":"old.puffin","file-size-in-bytes":100,` +
				`"file-footer-size-in-bytes":20,"blob-metadata":[]}],"STATISTICS":[],"snapshots":`
			a.Parent = bytes.Replace(a.Parent, []byte(`"snapshots":`), []byte(registry), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}, corrupt},
		{"Error: parent UUID differs", func(a *OverwriteMetadataArgs) { a.Table = a.Table.SetID(model.TableID{2}) }, corrupt},
		{"Error: proposed list is a manifest", func(a *OverwriteMetadataArgs) {
			a.ManifestList = strings.Replace(a.ManifestList, "snap-next", "next", 1)
		}, invalid},
		{"Error: another table owns list path", func(a *OverwriteMetadataArgs) {
			a.ManifestList = strings.Replace(a.ManifestList, "/items/", "/sales/", 1)
		}, invalid},
		{"Error: list reused", func(a *OverwriteMetadataArgs) {
			a.ManifestList = strings.Replace(a.ManifestList, "snap-next", "snap-7", 1)
		}, invalid},
		{"Error: snapshot ID reused", func(a *OverwriteMetadataArgs) { a.SnapshotID = 7 }, invalid},
		{"Error: clock predates selected metadata", func(a *OverwriteMetadataArgs) { a.TimestampMS = 9 }, invalid},
		{"Error: no representable next sequence", func(a *OverwriteMetadataArgs) {
			a.Parent = bytes.Replace(a.Parent, []byte(`"last-sequence-number":1`), []byte(`"last-sequence-number":9223372036854775807`), 1)
			ref := tb.Metadata
			ref.Digest, ref.Size = sha256.Sum256(a.Parent), int64(len(a.Parent))
			a.Table = a.Table.SetMetadata(ref)
		}, invalid},
	} {
		a := base
		if test.edit != nil {
			test.edit(&a)
		}
		for _, builder := range []struct {
			op    table.Operation
			build func(context.Context, OverwriteMetadataArgs) ([]byte, error)
		}{{table.OpOverwrite, BuildOverwriteMetadata}, {table.OpReplace, BuildCompactionMetadata}} {
			got, err := builder.build(t.Context(), a)
			if test.want != 0 {
				if got != nil || errors.Details(err).GetKind() != test.want {
					t.Fatalf("%s: wrong refusal: %v", test.name, err)
				}
				continue
			}
			if err != nil {
				t.Fatalf("%s: %v", test.name, err)
			}
			m, err := table.ParseMetadataBytes(got)
			if err != nil {
				t.Fatal(err)
			}
			s := m.CurrentSnapshot()
			if s == nil || s.SnapshotID != 251 || s.ParentSnapshotID == nil || *s.ParentSnapshotID != 7 ||
				s.SequenceNumber != 2 || s.TimestampMs != 12 || s.ManifestList != a.ManifestList || s.SchemaID == nil || *s.SchemaID != 0 ||
				s.Summary == nil || s.Summary.Operation != builder.op || len(m.Snapshots()) != 2 || m.SnapshotByID(7) == nil {
				t.Fatalf("%s: incorrect native snapshot: %v", test.name, s)
			}
			if test.name == "Success: moving main preserves branch policy and existing tag" {
				main := m.Ref()
				if main.MinSnapshotsToKeep == nil || *main.MinSnapshotsToKeep != 5 || main.MaxSnapshotAgeMs == nil ||
					*main.MaxSnapshotAgeMs != 12000 || main.MaxRefAgeMs == nil || *main.MaxRefAgeMs != 34000 {
					t.Fatalf("main lost its retention settings: %+v", main)
				}
				backup := false
				for name, ref := range m.Refs() {
					if name == "backup" && ref.SnapshotID == 7 && ref.Type == table.TagRef && ref.MaxRefAgeMs != nil && *ref.MaxRefAgeMs == 90000 {
						backup = true
					}
				}
				if !backup {
					t.Fatal("original tag was lost or moved")
				}
			}
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if got, err := BuildOverwriteMetadata(ctx, base); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled construction returned %d bytes: %v", len(got), err)
	}
}
