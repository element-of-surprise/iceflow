package catalog

import (
	"fmt"
	"strings"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/model"
)

// recoveryImage builds a publication image for measuring the parent or successor projection, not a signed snapshot.
func recoveryImage(n int) image {
	im := image{tables: make(map[model.TableName]*storage.CatalogTable, n), grants: []*storage.NamespaceGrant{{Namespace: "ns"}}}
	for i := n - 1; i >= 0; i-- {
		name := fmt.Sprintf("table%03d", i)
		im.tables[model.NewTableName("ns", name)] = &storage.CatalogTable{
			Table: &pb.TableIdentifier{Namespace: "ns", Name: name},
		}
	}
	return im
}

// TestGrantCandidateIsolation checks that assembling a replacement cannot overwrite the base grant or its table ACL.
func TestGrantCandidateIsolation(t *testing.T) {
	t.Parallel()
	name := model.NewTableName("ns", "table000")
	tests := []struct {
		name string
		set  *admin.GrantSet
	}{
		{"Success: remove namespace grants", &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{
			NamespaceCreate: &admin.NamespaceGrants{Namespace: "ns"},
		}}},
		{"Success: remove table grants", &admin.GrantSet{Grants: &admin.GrantSet_TableAcl{
			TableAcl: &admin.TableACL{Table: &pb.TableIdentifier{Namespace: "ns", Name: "table000"}},
		}}},
	}
	for _, test := range tests {
		was, now := recoveryImage(1), recoveryImage(1)
		was.tables[name].Acl = []*pb.Grant{{Principal: &pb.Principal{SubjectId: "reader"}}}
		if test.set.GetNamespaceCreate() != nil {
			now.grants = nil
			now.tables[name].Acl = was.tables[name].Acl
		}
		if err := checkGrants(t.Context(), test.set, was, now); err != nil {
			t.Fatalf("%s: %v", test.name, err)
		}
		if was.grants[0].GetNamespace() != "ns" || len(was.tables[name].Acl) != 1 {
			t.Fatalf("%s: comparison modified the base", test.name)
		}
	}
}

// TestCandidateMismatchOrder checks diagnostic precedence across changed, removed and additional tables.
func TestCandidateMismatchOrder(t *testing.T) {
	t.Parallel()
	was := recoveryImage(2)
	first := model.NewTableName("ns", "table000")
	was.tables[first].TableUuid = "first"
	now := recoveryImage(2)
	now.tables[first].TableUuid = "first"
	delete(now.tables, model.NewTableName("ns", "table001"))
	now.tables[first].MetadataLocation = "changed"
	extra := model.NewTableName("earlier", "table999")
	now.tables[extra] = &storage.CatalogTable{}
	tests := []struct {
		name, want string
		edit       func()
	}{
		{"Error: creation precedes change and drop", "creates table earlier.table999", func() {}},
		{"Error: change precedes drop", "changes table first", func() { delete(now.tables, extra) }},
		{"Error: first table removed", "drops table first", func() { delete(now.tables, first) }},
	}
	for _, test := range tests {
		test.edit()
		if err := expect(t.Context(), "test command", was, now); err == nil || !strings.Contains(err.Error(), test.want) {
			t.Errorf("%s: got %v, want %q", test.name, err, test.want)
		}
	}
}

// TestRecoveryImageBody checks that sorting is by table name and mutations during recovery cannot alter the image.
func TestRecoveryImageBody(t *testing.T) {
	t.Parallel()
	im := recoveryImage(2)
	body := im.body()
	if len(body.Tables) != 2 || body.Tables[0].Table.Name != "table000" || body.Tables[1].Table.Name != "table001" {
		t.Fatal("expected ordered recovery tables")
	}
	body.Tables[0].Table.Name = "changed"
	body.NamespaceCreateGrants[0].Namespace = "changed"
	if im.tables[model.NewTableName("ns", "table000")].Table.Name != "table000" || im.grants[0].Namespace != "ns" {
		t.Fatal("changing the recovery body changed its source image")
	}
}

// BenchmarkSingleWriterCandidate measures the table comparison for one metadata edit in a larger catalog.
// The base and candidate are independently allocated, as they are for a real comparison.
func BenchmarkSingleWriterCandidate(b *testing.B) {
	was := recoveryImage(256)
	now := recoveryImage(256)
	for name, t := range was.tables {
		t.TableUuid = name.Name()
		now.tables[name].TableUuid = name.Name()
	}
	writer := model.NewTableName("ns", "table000")
	now.tables[writer].MetadataLocation = "changed"
	writes := map[string]*storage.TableID{was.tables[writer].TableUuid: {Table: was.tables[writer].Table}}
	ctx := b.Context()
	b.ReportAllocs()
	for b.Loop() {
		if err := checkRequest(ctx, &pb.ExecuteTransactionRequest{}, writes, was, now); err != nil {
			b.Fatal(err)
		}
	}
}

// BenchmarkRecoveryImageBody measures preparing a single private body for the generation retention comparison.
func BenchmarkRecoveryImageBody(b *testing.B) {
	im := recoveryImage(256)
	b.ReportAllocs()
	for b.Loop() {
		_ = im.body()
	}
}
