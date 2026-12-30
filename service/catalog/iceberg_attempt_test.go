package catalog

import (
	"strings"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/model"
)

// TestIcebergAttempt checks exact table, role and attempt matching on canonical escaped names.
func TestIcebergAttempt(t *testing.T) {
	t.Parallel()
	s := Scope{Account: "fixture", Container: "warehouse", Prefix: "area one"}
	key := model.NewAttemptKey(model.TransactionID(strings.Repeat("a", 64)), 1)
	table := model.NewTableName("ns", "one")
	other := model.NewTableName("ns", "one more")
	space, err := s.IcebergAttempt(t.Context(), key)
	if err != nil {
		t.Fatal(err)
	}
	loc, err := s.IcebergOutput(t.Context(), table, key, uuid.New(), RoleIcebergManifestList)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name  string
		loc   string
		table model.TableName
		role  ObjectRole
		want  bool
	}{
		{"Success: scoped list", loc, table, RoleIcebergManifestList, true},
		{"Error: other table in the same attempt", loc, other, RoleIcebergManifestList, false},
		{"Error: list masquerading as a manifest", loc, table, RoleIcebergManifest, false},
		{"Error: index roles are not native graph outputs", loc, table, RoleIndexManifest, false},
		{"Error: decoded prefix is not a canonical URI", strings.Replace(loc, "%20", " ", 1), table, RoleIcebergManifestList, false},
		{"Error: attempt decimal prefix is not the same attempt", strings.Replace(loc, "/1/metadata/", "/10/metadata/", 1), table, RoleIcebergManifestList, false},
	} {
		if got := space.Matches(test.loc, test.table, test.role); got != test.want {
			t.Fatalf("%s: matched %t", test.name, got)
		}
	}
}
