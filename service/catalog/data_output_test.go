package catalog

import (
	"strings"
	"testing"
	"uuid"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestDataOutput requires the complete canonical attempt namespace including prefix escaping and full-name limits.
func TestDataOutput(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	id := uuid.New()
	tx := model.TransactionID(strings.Repeat("a", 64))
	name := model.NewTableName("sales", "line items")
	base := Scope{Account: "fixture", Container: "warehouse", Prefix: "area one"}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if loc, err := base.DataOutput(ended, name, model.NewAttemptKey(tx, 3), id); loc != "" || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled name construction returned %q, %v", loc, err)
	}

	for _, test := range []struct {
		name string
		edit func(*Scope, *model.TableName, *model.AttemptKey, *uuid.UUID)
	}{
		{"Success: exact escaped scoped location", nil},
		{"Error: transaction contains a path", func(_ *Scope, _ *model.TableName, k *model.AttemptKey, _ *uuid.UUID) {
			*k = model.NewAttemptKey(tx+"/extra", 3)
		}},
		{"Error: attempt zero", func(_ *Scope, _ *model.TableName, k *model.AttemptKey, _ *uuid.UUID) { *k = model.NewAttemptKey(tx, 0) }},
		{"Error: injected table path", func(_ *Scope, n *model.TableName, _ *model.AttemptKey, _ *uuid.UUID) {
			*n = model.NewTableName("sales", "a/b")
		}},
		{"Error: missing output ID", func(_ *Scope, _ *model.TableName, _ *model.AttemptKey, id *uuid.UUID) { *id = uuid.Nil() }},
		{"Error: trailing dot in table", func(_ *Scope, n *model.TableName, _ *model.AttemptKey, _ *uuid.UUID) {
			*n = model.NewTableName("sales", "items.")
		}},
		{"Error: backslash in table", func(_ *Scope, n *model.TableName, _ *model.AttemptKey, _ *uuid.UUID) {
			*n = model.NewTableName("sales", `a\b`)
		}},
		{"Error: otherwise valid prefix leaves too few segments", func(s *Scope, _ *model.TableName, _ *model.AttemptKey, _ *uuid.UUID) {
			s.Prefix = strings.Repeat("p/", 247) + "p"
		}},
		{"Error: otherwise valid prefix leaves insufficient room", func(s *Scope, _ *model.TableName, _ *model.AttemptKey, _ *uuid.UUID) {
			s.Prefix = strings.Repeat("a", 1000)
		}},
	} {
		s, n, key, file := base, name, model.NewAttemptKey(tx, 3), id
		if test.edit != nil {
			test.edit(&s, &n, &key, &file)
		}
		loc, err := s.DataOutput(ctx, n, key, file)
		if test.edit != nil {
			if loc != "" || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatalf("%s: returned %q, %v", test.name, loc, err)
			}
		} else if err != nil || loc != "az://warehouse/area%20one/tables/sales/line%20items/attempts/"+string(tx)+"/3/data/"+id.String()+".parquet" ||
			!s.MatchesTableObject(loc, name, RoleData, "") {
			t.Fatalf("%s: wrong canonical location %q: %v", test.name, loc, err)
		}
	}
}

// TestIcebergOutput checks role discrimination under one exact attempt, including the manifest/list name split.
func TestIcebergOutput(t *testing.T) {
	t.Parallel()
	s := Scope{Account: "fixture", Container: "warehouse"}
	name, id := model.NewTableName("ns", "t"), uuid.New()
	key := model.NewAttemptKey(model.TransactionID(strings.Repeat("a", 64)), 2)
	for _, test := range []struct {
		role   ObjectRole
		suffix string
	}{
		{RoleData, "data/" + id.String() + ".parquet"},
		{RoleIcebergMetadata, "metadata/" + id.String() + ".metadata.json"},
		{RoleIcebergManifestList, "metadata/snap-" + id.String() + ".avro"},
		{RoleIcebergManifest, "metadata/" + id.String() + ".avro"},
		{RoleIndexManifest, ""},
	} {
		loc, err := s.IcebergOutput(t.Context(), name, key, id, test.role)
		if test.suffix == "" {
			if loc != "" || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
				t.Fatalf("index is not a native table output: %q, %v", loc, err)
			}
			continue
		}
		if err != nil || loc != "az://warehouse/tables/ns/t/attempts/"+string(key.Transaction())+"/2/"+test.suffix ||
			!s.MatchesTableObject(loc, name, test.role, "") {
			t.Fatalf("wrong attempt or role: %q, %v", loc, err)
		}
	}
}
