package catalog

import (
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// IcebergAttempt is one validated naming scope and attempt, not a catalog registration. Its zero value matches nothing.
type IcebergAttempt struct {
	layout layout
	key    model.AttemptKey
}

// IcebergAttempt constructs a local naming scope from this Store's configuration. It does not consult the
// catalog, establish that the transaction exists, or authorize an upload.
func (s *Store) IcebergAttempt(ctx context.Context, key model.AttemptKey) (IcebergAttempt, error) {
	if s == nil {
		return IcebergAttempt{}, errors.ErrInvalidArgument(ctx, errors.New("missing catalog for Iceberg output"))
	}
	return s.args.Scope.IcebergAttempt(ctx, key)
}

// IcebergAttempt checks the scope and attempt identity without consulting a catalog, credential or clock.
func (s Scope) IcebergAttempt(ctx context.Context, key model.AttemptKey) (IcebergAttempt, error) {
	if err := ctx.Err(); err != nil {
		return IcebergAttempt{}, err
	}
	if err := s.Validate(); err != nil {
		return IcebergAttempt{}, errors.ErrInvalidArgument(ctx, err)
	}
	if !hexText.MatchString(string(key.Transaction())) || key.Attempt() == 0 {
		return IcebergAttempt{}, errors.ErrInvalidArgument(ctx, errors.New("invalid Iceberg transaction or attempt"))
	}
	return IcebergAttempt{newLayout(s), key}, nil
}

// Matches reports whether location is the canonical managed name of a data, metadata, manifest or manifest-list
// object of this exact table and attempt. It checks neither the object's existence nor permission to create it.
func (a IcebergAttempt) Matches(location string, table model.TableName, role ObjectRole) bool {
	name, ok := a.tableOf(location, role)
	return ok && name == table
}

// tableOf recognizes a canonical Iceberg file of the attempt and returns its table, not a grant to write it.
func (a IcebergAttempt) tableOf(location string, role ObjectRole) (model.TableName, bool) {
	var zero model.TableName
	if a.key.Attempt() == 0 {
		return zero, false
	}
	switch role {
	case RoleData, RoleIcebergMetadata, RoleIcebergManifest, RoleIcebergManifestList:
	default:
		return zero, false
	}
	rel, ok := a.layout.relative(location)
	if !ok {
		return zero, false
	}
	var parts managedName
	got, ok := parts.parse(rel)
	if !ok || got != uploadRoles[role] {
		return zero, false
	}
	table := model.NewTableName(parts[1], parts[2])
	return table, model.TransactionID(parts[4]) == a.key.Transaction() && parseAttempt(parts[5]) == a.key.Attempt()
}
