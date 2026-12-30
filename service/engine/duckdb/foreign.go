package duckdb

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/gostdlib/db/sqldb"
)

// ForeignInput supplies one observed referencing relation and its parent to a bounded native FK scan.
type ForeignInput struct {
	// Database is a caller-owned isolated and resource-limited DuckDB, with external access disabled.
	Database *sqldb.DB
	// Compiler binds the stored FK on the selected child to the target key on the selected parent.
	Compiler *compile.Compiler
	// Rows must supply the complete authorized parent relation from the same protected overlay as the child.
	// For a self-reference Children must be complete: the separate Parents batch is never consulted.
	Rows compile.ForeignRowsArgs
}

// RejectForeignViolation returns permanent ConstraintViolation naming the child FK for a verified positive
// orphan count. Without a complete parent relation an apparent orphan could actually have a parent; this
// function cannot authenticate the caller's completeness assertion. Nil is not a receipt or permission to write.
// The caller selects timing. No deletes, cascades or other mutations run. Compile, native, cleanup and
// cancellation failures are not constraint violations.
func RejectForeignViolation(ctx context.Context, a ForeignInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	stmt, err := a.Compiler.ForeignKeyRows(ctx, a.Rows)
	if err != nil {
		return err
	}
	return rejectCount(ctx, a.Database, stmt, a.Rows.Children.NumRows(), a.Rows.Key.Constraint())
}

// validate refuses missing native dependencies before compiling any relation.
func (a ForeignInput) validate(ctx context.Context) error {
	if a.Compiler == nil || a.Database == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("foreign key scan requires a database and compiler"))
	}
	return nil
}

// RestrictDeleteInput supplies the native dependencies and inputs for one distinct-table ON DELETE RESTRICT check.
type RestrictDeleteInput struct {
	// Database is the caller's isolated, resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the stored action and key pairing.
	Compiler *compile.Compiler
	// Rows must satisfy the operation-wide child and parent input contract of [compile.RestrictDeleteArgs].
	Rows compile.RestrictDeleteArgs
}

// RejectRestrictedDelete returns a permanent ConstraintViolation naming the child FK only on a verified positive count.
// Missing dependencies return InvalidArgument. Compilation, native execution, cleanup and cancellation failures must
// block the delete but are not violations. The caller schedules the check; it ignores the FK's deferral mode.
// It checks caller-supplied relations without authenticating their provenance
// or completeness, deleting rows, running cascades, validating a final overlay or producing a write receipt.
func RejectRestrictedDelete(ctx context.Context, a RestrictDeleteInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	stmt, err := a.Compiler.RestrictDeleteRows(ctx, a.Rows)
	if err != nil {
		return err
	}
	bound := a.Rows.References.NumRows()
	if a.Rows.Deleted.NumRows() == 0 {
		bound = 0
	}
	return rejectCount(ctx, a.Database, stmt, bound, a.Rows.Key.Constraint())
}

// validate requires both native dependencies, even when either materialized relation is empty.
func (a RestrictDeleteInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("delete reference scan requires a database and compiler"))
	}
	return nil
}

// SelfDeleteInput supplies native resources and one marked pre-operation relation for a delete-only self-FK check.
type SelfDeleteInput struct {
	// Database is a caller-owned isolated, resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the self-FK and binds the marked pre-operation relation.
	Compiler *compile.Compiler
	// Rows must meet [compile.SelfDeleteArgs]'s completeness and selection contract. Its mask must remain
	// unchanged until this call returns.
	Rows compile.SelfDeleteArgs
}

// validate refuses incomplete native dependencies before checking the selected rule or mask.
func (a SelfDeleteInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("self delete scan requires a database and compiler"))
	}
	return nil
}

// RejectRestrictedSelfDelete returns a permanent violation naming the stored self-FK only after a clean positive
// count within the number of surviving rows, or zero allowed witnesses when nothing was deleted.
// Missing native dependencies return InvalidArgument before compilation. Other errors
// block the caller without naming a violation. This does not schedule an action, authenticate inputs, delete
// rows or produce a final validation receipt. Cancellation observed before count delivery discards the result.
func RejectRestrictedSelfDelete(ctx context.Context, a SelfDeleteInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	stmt, err := a.Compiler.SelfRestrictDeleteRows(ctx, a.Rows)
	if err != nil {
		return err
	}
	survivors := 0
	for _, deleted := range a.Rows.Deleted {
		if !deleted {
			survivors++
		}
	}
	if survivors == len(a.Rows.Deleted) {
		survivors = 0
	}
	return rejectCount(ctx, a.Database, stmt, survivors, a.Rows.Key.Constraint())
}

// RestrictUpdateInput supplies the native dependencies and protected images for one ON UPDATE RESTRICT check.
type RestrictUpdateInput struct {
	// Database is the caller's isolated, resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the stored action and key pairing.
	Compiler *compile.Compiler
	// Rows must satisfy the completeness and pre-operation pairing contract of [compile.RestrictUpdateArgs].
	Rows compile.RestrictUpdateArgs
}

// RejectRestrictedUpdate returns permanent ConstraintViolation naming the child FK only for a verified positive
// count within the child-row bound (zero for no updated parents). Missing dependencies are InvalidArgument.
// Compilation, native execution, cancellation and cleanup errors block the update without naming a violation.
// The caller schedules the check. It authenticates neither the inputs nor their pairing and issues no write permit.
func RejectRestrictedUpdate(ctx context.Context, a RestrictUpdateInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	stmt, err := a.Compiler.RestrictUpdateRows(ctx, a.Rows)
	if err != nil {
		return err
	}
	bound := a.Rows.References.NumRows()
	if a.Rows.Before.NumRows() == 0 {
		bound = 0
	}
	return rejectCount(ctx, a.Database, stmt, bound, a.Rows.Key.Constraint())
}

// validate refuses absent native dependencies before compiling the images.
func (a RestrictUpdateInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("update reference scan requires a database and compiler"))
	}
	return nil
}

// SelfUpdateInput supplies the native dependencies and complete paired images for an update-only self-FK check.
type SelfUpdateInput struct {
	// Database is the caller's isolated, resource-limited DuckDB with external access disabled.
	Database *sqldb.DB
	// Compiler resolves the stored self-reference and its update action.
	Compiler *compile.Compiler
	// Rows must meet [compile.SelfUpdateArgs]'s input, completeness and pairing contract.
	Rows compile.SelfUpdateArgs
}

// validate refuses incomplete native dependencies before binding either image.
func (a SelfUpdateInput) validate(ctx context.Context) error {
	if a.Database == nil || a.Compiler == nil {
		return errors.ErrInvalidArgument(ctx, errors.New("self update scan requires a database and compiler"))
	}
	return nil
}

// RejectRestrictedSelfUpdate returns a permanent violation naming the self-FK only after a clean positive count
// bounded by the number of post-update child rows. Missing native dependencies return InvalidArgument.
// Cancellation observed before count delivery discards the result. Other failures do not name a violation.
// No row pairing, cascade discovery, update, authorization or final validation receipt is supplied by this check.
func RejectRestrictedSelfUpdate(ctx context.Context, a SelfUpdateInput) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := a.validate(ctx); err != nil {
		return err
	}
	stmt, err := a.Compiler.SelfRestrictUpdateRows(ctx, a.Rows)
	if err != nil {
		return err
	}
	return rejectCount(ctx, a.Database, stmt, a.Rows.After.NumRows(), a.Rows.Key.Constraint())
}
