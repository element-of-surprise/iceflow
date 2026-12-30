package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// RestoreImage supplies one complete final relation. The caller must establish its provenance, completeness,
// schema compatibility and registration lifetime; a successful rule check establishes none of them.
type RestoreImage struct {
	// Schema is the hydrated schema selected for this table's final image.
	Schema model.Schema
	// Rows contains all proposed rows for an explicit target, or all unchanged current rows for a peer.
	Rows model.Batch
}

// RestoreRowsArgs supplies one trusted current definition inventory and its exact final-image participants.
type RestoreRowsArgs struct {
	// Rules selects explicit replacement targets and bounds discovery on the current catalog snapshot.
	Rules RestoreRuleArgs
	// Images must contain exactly the participants returned by discovery, without historical rule definitions.
	Images map[model.TableID]RestoreImage
	// Database is an isolated caller-owned DuckDB with native resource limits and external access disabled.
	Database *sqldb.DB
	// Compiler bounds local and foreign row probes.
	Compiler *compile.Compiler
}

// CheckRestoreRows checks all current local rules on explicit replacement targets, then every incident current
// FK against complete supplied final images, including deferred definitions. It takes no prior inventory and
// performs no cascades. It checks final rule satisfaction only, not statement timing, writer authority, source
// provenance, completeness of the supplied rows, or commit eligibility. It does not stage any object.
func CheckRestoreRows(ctx context.Context, a RestoreRowsArgs) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("restore row checks require bounded native compute"))
	}
	rules, err := DiscoverRestoreRules(ctx, a.Rules)
	if err != nil {
		return err
	}
	if len(a.Images) != len(rules.Reads) {
		return errors.ErrInvalidArgument(ctx, errors.New("restore images differ from discovered participants"))
	}
	for _, id := range rules.Reads {
		im, ok := a.Images[id]
		if !ok || im.Schema == (model.Schema{}) || im.Rows == (model.Batch{}) {
			return errors.ErrInvalidArgument(ctx, errors.New("incomplete restore participant image"))
		}
	}
	tables := make(map[model.TableID]model.ImTable, len(rules.Reads))
	for _, t := range a.Rules.Snapshot.GetTables().All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if im, ok := a.Images[t.GetID()]; ok {
			tables[t.GetID()] = t.SetSchema(im.Schema)
		}
	}
	for _, key := range rules.Local {
		if err := duckdb.RejectLocalViolation(ctx, duckdb.CheckInput{Database: a.Database, Compiler: a.Compiler, Key: key, Table: tables[key.Table()], Batch: a.Images[key.Table()].Rows}); err != nil {
			return err
		}
	}
	for _, fk := range rules.Foreign {
		c, p := fk.Child.Table(), fk.Parent.Table()
		rows := compile.ForeignRowsArgs{Key: fk.Child, Child: tables[c], Children: a.Images[c].Rows, Parent: tables[p], Parents: a.Images[p].Rows}
		if err := duckdb.RejectForeignViolation(ctx, duckdb.ForeignInput{Database: a.Database, Compiler: a.Compiler, Rows: rows}); err != nil {
			return err
		}
	}
	return ctx.Err()
}
