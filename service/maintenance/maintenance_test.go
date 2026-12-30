package maintenance_test

import (
	"strings"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/maintenance"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
)

// TestCollectInvalidScope requires an invalid namespace, prefix or attempt selector to fail without calling the
// repository. The embedded interface has no implementation: even a read-only listing is unexpected.
func TestCollectInvalidScope(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := maintenance.New(ctx, maintenance.NewArgs{Store: &blob.Azure{}, Catalog: struct{ catalog.Repository }{},
		Tables: &tableio.Manager{}, Transactions: &transaction.Coordinator{}, Interval: time.Minute,
		OrphanGrace: time.Hour, History: time.Hour, Results: time.Hour, IcebergAge: time.Hour, IcebergCount: 1})
	if err != nil {
		t.Fatal(err)
	}
	tx := model.TransactionID(strings.Repeat("0", 64))
	key := model.NewAttemptKey(tx, 1)
	table := model.NewTableName("sales", "items")
	for _, test := range []struct {
		name string
		call func() error
	}{
		{"Error: empty namespace cannot select every namespace", func() error { return m.CollectNamespace(ctx, "", 1) }},
		{"Error: namespace prefix contains a slash", func() error { return m.CollectNamespacePrefix(ctx, "sales/", 1) }},
		{"Error: invalid namespace for a table prefix", func() error { return m.CollectTablePrefix(ctx, ".", "items", 1) }},
		{"Error: empty table prefix cannot select all tables", func() error { return m.CollectTablePrefix(ctx, "sales", "", 1) }},
		{"Error: attempt directory has an invalid table", func() error {
			return m.CollectAttempt(ctx, catalog.OutputDirectory{Table: model.NewTableName("sales", ".."), Attempt: key}, 1)
		}},
		{"Error: attempt directory has a zero attempt", func() error {
			return m.CollectAttempt(ctx, catalog.OutputDirectory{Table: table, Attempt: model.NewAttemptKey(tx, 0)}, 1)
		}},
		{"Error: result attempt has a noncanonical transaction", func() error {
			return m.CollectAttemptResult(ctx, model.NewAttemptKey(model.TransactionID(strings.Repeat("A", 64)), 1), 1)
		}},
	} {
		if err := test.call(); errors.Type(errors.Details(err).GetKind()) != errors.TypeInvalidArgument {
			t.Errorf("%s: expected invalid argument, got %v", test.name, err)
		}
	}
}

// TestMaintenanceNew checks typed-nil dependencies before any GC or scheduling work can be admitted.
func TestMaintenanceNew(t *testing.T) {
	t.Parallel()
	valid := maintenance.NewArgs{Store: &blob.Azure{}, Catalog: &catalog.Store{}, Tables: &tableio.Manager{},
		Transactions: &transaction.Coordinator{}, Interval: time.Minute, OrphanGrace: time.Hour,
		History: time.Hour, Results: time.Hour, IcebergAge: time.Hour, IcebergCount: 1}
	tests := []struct {
		name    string
		edit    func(*maintenance.NewArgs)
		wantErr bool
	}{
		{"Success: borrowed dependencies", nil, false},
		{"Error: typed nil storage", func(a *maintenance.NewArgs) { a.Store = (*blob.Azure)(nil) }, true},
		{"Error: typed nil catalog", func(a *maintenance.NewArgs) { a.Catalog = (*catalog.Store)(nil) }, true},
	}
	for _, test := range tests {
		a := valid
		if test.edit != nil {
			test.edit(&a)
		}
		m, err := maintenance.New(t.Context(), a)
		if (err != nil) != test.wantErr || (m == nil) != test.wantErr {
			t.Error(test.name, err)
		}
	}
}
