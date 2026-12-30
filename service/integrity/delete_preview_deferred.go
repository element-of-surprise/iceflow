package integrity

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// PreviewCheckArgs bounds one read-only deferred-FK check on the preview's own post-operation images.
type PreviewCheckArgs struct {
	// InputRows bounds all positions in distinct pending parent and child tables, counting each only once.
	InputRows int
	// Database is the caller-owned isolated resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler binds the original pending FK definitions.
	Compiler *compile.Compiler
}

// CheckDeferredSurvivors evaluates this DELETE's deferred inbound foreign keys on the exact frozen state
// immediately after the operation, including unchanged pending participants. It takes no replacement row map
// and does not consult the replaceable public Observation. Each call checks every captured obligation until the
// first failure, including when a previous call passed. A nil or zero preview, invalid resources, an exhausted
// row bound, cancellation or a failed check returns an error. A constraint violation identifies the FK.
// This does not consume any debt or establish final transaction validity: later operations may repair this
// state or introduce violations. Use [DeleteObservation.RecheckDeferred] for a different current overlay.
func (p *DeletePreview) CheckDeferredSurvivors(ctx context.Context, a PreviewCheckArgs) error {
	if p == nil {
		if err := ctx.Err(); err != nil {
			return err
		}
		return errors.ErrInvalidArgument(ctx, errors.New("deferred survivor checks require a successful DELETE preview"))
	}
	return p.debt.check(ctx, DeferredDeleteInput{After: p.after, InputRows: a.InputRows, Database: a.Database, Compiler: a.Compiler})
}
