package integrity

import (
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/constraintbind"
	"github.com/element-of-surprise/iceflow/service/model"
)

// RowObligation describes only a stored rule's row check after a completed statement and its referential
// actions. Zero is not a decision. No value certifies that a check ran or that a write may proceed.
type RowObligation uint8

const (
	// CheckLocalRows requires the complete single-table rule now.
	CheckLocalRows RowObligation = iota + 1
	// CheckForeignRows requires the complete parent-existence check now.
	CheckForeignRows
	// CheckPrimaryNulls requires the PK NULL check now while uniqueness remains pending.
	CheckPrimaryNulls
	// CheckDeferred leaves the row check pending, not satisfied. RESTRICT and cascade actions are not deferred.
	CheckDeferred
)

// ModeOverrides holds request-local constraint mode selections. Absence leaves the declared initial mode intact.
type ModeOverrides = map[model.ConstraintKey]pb.ConstraintMode

// StatementCheck resolves a rule from a caller-trusted table without copying its definition, and applies its mode override.
// modes may be nil and must not change during the call. An absent entry uses the stored initial mode; a
// present unspecified/unknown mode or a non-deferrable rule set to deferred is refused. Selection has no
// side effects. It does not implement SetConstraintMode, immediate RESTRICT actions, cascades, pending-work
// tracking or final validation, which must still check every affected rule regardless of this answer.
// A malformed key or override is InvalidArgument; an absent, ambiguous or ineligible rule is InvalidConstraint.
// Cancellation returns no obligation.
func StatementCheck(ctx context.Context, key model.ConstraintKey, t model.ImTable, modes ModeOverrides) (RowObligation, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	if t.GetID().IsZero() || key.Table() != t.GetID() || key.Constraint() == "" {
		return 0, errors.ErrInvalidArgument(ctx, errors.New("constraint key does not select statement table"))
	}
	rule, err := constraintbind.Lookup(ctx, t, key.Constraint())
	if err != nil {
		return 0, err
	}
	timing := rule.Timing()
	deferred := timing.InitiallyDeferred
	if mode, ok := modes[key]; ok {
		switch mode {
		case pb.ConstraintMode_CONSTRAINT_MODE_IMMEDIATE:
			deferred = false
		case pb.ConstraintMode_CONSTRAINT_MODE_DEFERRED:
			if !timing.Deferrable {
				return 0, errors.E(ctx, errors.CatTable, errors.TypeInvalidConstraint, errors.Join(errors.New("cannot defer a non-deferrable rule"), errors.ErrPermanent))
			}
			deferred = true
		default:
			return 0, errors.ErrInvalidArgument(ctx, errors.New("invalid stored request-local constraint mode"))
		}
	}
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	switch {
	case deferred && timing.Primary:
		return CheckPrimaryNulls, nil
	case deferred:
		return CheckDeferred, nil
	case timing.Foreign:
		return CheckForeignRows, nil
	default:
		return CheckLocalRows, nil
	}
}
