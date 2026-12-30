package tableio

import (
	"bytes"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestCaptureFlat checks one-pass capture, independent mutable output and no partial graph after a late refusal.
func TestCaptureFlat(t *testing.T) {
	t.Parallel()
	files := map[string][]byte{}
	tb, _ := closureTable(t, files, "items", model.TableID{1})
	scope := catalog.Scope{Account: "fixture", Container: "warehouse"}
	other := tb.Immutable()
	other = other.SetName(model.NewTableName("ns", "archive"))
	forbidden := func(context.Context, string, catalog.ObjectRole, int64) ([]byte, error) {
		t.Fatal("foreign table path must be refused before an object read")
		return nil, nil
	}
	if out, err := captureFlat(t.Context(), scope, other, forbidden, rewriteFields); out.Rows.Batch.Wire() != nil ||
		len(out.Image.Objects) != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION {
		t.Fatalf("out-of-profile capture returned partial data or wrong classification: %v", err)
	}
	fault := errors.New("fixture refuses manifest-list read")
	for _, test := range []struct {
		name    string
		wantErr bool
	}{
		{"Success: current metadata and empty manifest list", false},
		{"Error: source fails after verified metadata", true},
	} {
		reads := map[string]int{}
		get := func(_ context.Context, loc string, role catalog.ObjectRole, limit int64) ([]byte, error) {
			reads[loc]++
			b, ok := files[loc]
			if !ok || reads[loc] != 1 || int64(len(b)) > limit {
				t.Fatalf("%s: wrong source read %q", test.name, loc)
			}
			if test.wantErr && role == catalog.RoleIcebergManifestList {
				return nil, fault
			}
			return b, nil
		}
		out, err := captureFlat(t.Context(), scope, tb.Immutable(), get, rewriteFields)
		if len(reads) != 2 {
			t.Fatalf("%s: wanted exactly two source objects: %v", test.name, reads)
		}
		if test.wantErr {
			if !errors.Is(err, fault) || out.Rows.Schema.Wire() != nil || len(out.Image.Objects) != 0 {
				t.Fatalf("%s: partial capture or lost source error: %v", test.name, err)
			}
			continue
		}
		if err != nil || len(out.Image.Objects) != 2 || out.Rows.Batch.Wire() == nil || out.Rows.Batch.NumRows() != 0 {
			t.Fatalf("%s: incomplete capture: %v", test.name, err)
		}
		for _, o := range out.Image.Objects {
			b := files[o.Object.Ref.Location]
			if !bytes.Equal(b, o.Bytes) {
				t.Fatalf("%s: captured object differs from source", test.name)
			}
			o.Bytes[0] ^= 1
			if bytes.Equal(b, o.Bytes) {
				t.Fatalf("%s: caller owns a mutable alias of source bytes", test.name)
			}
		}
	}
}
