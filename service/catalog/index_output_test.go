package catalog

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/model"
)

// TestIndexOutput checks exact escaping and attempt/constraint separation without granting Iceberg-native roles.
func TestIndexOutput(t *testing.T) {
	t.Parallel()
	s := Scope{Account: "fixture", Container: "warehouse", Prefix: "area one"}
	tx := strings.Repeat("a", 64)
	a, err := s.IcebergAttempt(t.Context(), model.NewAttemptKey(model.TransactionID(tx), 10))
	if err != nil {
		t.Fatal(err)
	}
	f := IndexFile{Table: model.NewTableName("sales", "two words"), Constraint: uuid.New().String(), ID: uuid.New()}
	want := "az://warehouse/area%20one/tables/sales/two%20words/attempts/" + tx + "/10/indexes/" + f.Constraint + "/" + f.ID.String()
	tests := []struct {
		name    string
		role    ObjectRole
		change  func(*IndexFile)
		ext     string
		wantErr bool
	}{
		{"Success: index run", RoleIndexRun, nil, ".sst", false},
		{"Success: index manifest", RoleIndexManifest, nil, ".pb", false},
		{"Error: data role", RoleData, nil, "", true},
		{"Error: display name is not a stored ID", RoleIndexRun, func(f *IndexFile) { f.Constraint = "primary" }, "", true},
		{"Error: missing file ID", RoleIndexRun, func(f *IndexFile) { f.ID = uuid.Nil() }, "", true},
		{"Error: oversized namespace", RoleIndexRun, func(f *IndexFile) { f.Table = model.NewTableName(strings.Repeat("\U00010000", 1025), "items") }, "", true},
	}
	for _, test := range tests {
		file := f
		file.Role = test.role
		if test.change != nil {
			test.change(&file)
		}
		loc, err := a.IndexOutput(t.Context(), file)
		if (err != nil) != test.wantErr || test.wantErr && loc != "" || !test.wantErr &&
			(loc != want+test.ext || !s.MatchesTableObject(loc, f.Table, test.role, f.Constraint) || a.Matches(loc, f.Table, test.role)) {
			t.Errorf("%s: %q, %v", test.name, loc, err)
		}
	}
}
