// Package engine defines safe, disposable compute without catalog publication authority.
package engine

import (
	"fmt"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/db/safe"
)

// Statement is a compiler product: trusted SQL with positional arguments and a separately frozen output schema.
type Statement struct {
	// Query must originate from trusted constants or a trusted builder.
	Query safe.Query
	// Args holds positional values in placeholder order. Its creator must not retain mutable access to the slice.
	Args immutable.Slice[any]
	// Result retains ordered logical labels and types, independent of the engine's physical column names.
	Result model.ResultSchema
}

// Validate checks the SQL safety marker and the concrete argument types without invoking caller code or executing
// SQL. Only nil, bool, int32, int64, float32, float64 and string are supported. Reference-bearing values, including
// byte slices and driver.Valuer implementations, are not accepted. This does not parse SQL or verify placeholder count.
func (s Statement) Validate(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if !s.Query.IsSafe() {
		return errors.ErrInvalidArgument(ctx, errors.New("engine statement requires trusted SQL"))
	}
	for i, arg := range s.Args.All() {
		if err := ctx.Err(); err != nil {
			return err
		}
		switch arg.(type) {
		case nil, bool, int32, int64, float32, float64, string:
		default:
			return errors.ErrInvalidArgument(ctx, fmt.Errorf("unsupported engine argument %d of type %T", i, arg))
		}
	}
	return nil
}

type Limits struct {
	MemoryBytes int64
	SpillBytes  int64
	Threads     int
	PageRows    int
	PageBytes   int64
}

type Binding struct {
	Table        model.TableID
	Name         model.TableName
	LogicalAlias string
	Metadata     model.ObjectRef
	Schema       model.Schema
	FieldNames   immutable.Map[int32, string]
	Alias        string
}

type OpenArgs struct {
	Bindings  immutable.Slice[Binding]
	Limits    Limits
	Directory string
}

type Rows interface {
	Schema() model.ResultSchema
	Next(context.Context) (model.Batch, bool, error)
	Close(context.Context) error
}

type Session interface {
	Query(context.Context, Statement) (Rows, error)
	Export(context.Context, ExportArgs) (model.StagedTable, error)
	Close(context.Context) error
}

type ExportArgs struct {
	Statement Statement
	Schema    model.Schema
	Table     model.TableID
	Directory string
}

type Factory interface {
	Open(context.Context, OpenArgs) (Session, error)
	Close(context.Context) error
}
