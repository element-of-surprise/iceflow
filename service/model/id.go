package model

import (
	"fmt"
	"uuid"

	"github.com/element-of-surprise/iceflow/internal/uuidtext"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// ParseTableID parses the canonical text of a non-nil table UUID: 36 lowercase hex digits and hyphens. It accepts
// any UUID version and rejects every other spelling, including the nil UUID, as a permanent invalid argument. A done
// ctx returns its own cancellation or deadline error.
func ParseTableID(ctx context.Context, s string) (TableID, error) {
	u, err := parseID(ctx, "table", s)
	return TableID(u), err
}

// String returns the canonical lowercase text of a nonzero TableID, and the empty string for the zero TableID.
func (t TableID) String() string { return formatID(uuid.UUID(t)) }

// IsZero reports whether t is the zero TableID, the nil UUID, which names no table.
func (t TableID) IsZero() bool { return t == TableID{} }

// Compare orders TableIDs by their bytes, which is also the order of their canonical text. It returns -1, 0 or +1.
func (t TableID) Compare(u TableID) int { return uuid.UUID(t).Compare(uuid.UUID(u)) }

// ParseSnapshotID parses the canonical text of a non-nil snapshot UUID as ParseTableID parses a table's.
func ParseSnapshotID(ctx context.Context, s string) (SnapshotID, error) {
	u, err := parseID(ctx, "snapshot", s)
	return SnapshotID(u), err
}

// SelectedSnapshotID decodes a selector without contacting the catalog. A nil selector or explicit current=true
// selects the current head (zero ID); a historical selection requires a canonical nonzero ID. An unset, typed-nil
// or false explicit choice or a selector with unknown wire fields is invalid. Success establishes neither
// existence nor a right to read.
func SelectedSnapshotID(ctx context.Context, sel *pb.SnapshotSelection) (SnapshotID, error) {
	if err := ctx.Err(); err != nil {
		return SnapshotID{}, boundaryError(ctx, err)
	}
	if sel == nil {
		return SnapshotID{}, nil
	}
	if len(sel.ProtoReflect().GetUnknown()) != 0 {
		return SnapshotID{}, errors.ErrInvalidArgument(ctx, errors.New("snapshot selector contains unknown fields"))
	}
	switch v := sel.GetSelection().(type) {
	case *pb.SnapshotSelection_SnapshotId:
		if v != nil {
			return ParseSnapshotID(ctx, v.SnapshotId)
		}
	case *pb.SnapshotSelection_Current:
		if v != nil && v.Current {
			return SnapshotID{}, nil
		}
	}
	return SnapshotID{}, errors.ErrInvalidArgument(ctx, errors.New("invalid snapshot selection"))
}

// String returns the canonical lowercase text of a nonzero SnapshotID, and the empty string for the zero SnapshotID.
func (s SnapshotID) String() string { return formatID(uuid.UUID(s)) }

// IsZero reports whether s is the zero SnapshotID, the nil UUID, which names no snapshot.
func (s SnapshotID) IsZero() bool { return s == SnapshotID{} }

// Compare orders SnapshotIDs as Compare orders TableIDs: by their bytes, which is also the order of their canonical
// text. It returns -1, 0 or +1.
func (s SnapshotID) Compare(u SnapshotID) int { return uuid.UUID(s).Compare(uuid.UUID(u)) }

// ParseRegistrationID parses the canonical text of a non-nil registration UUID as ParseTableID parses a table's.
func ParseRegistrationID(ctx context.Context, s string) (RegistrationID, error) {
	u, err := parseID(ctx, "registration", s)
	return RegistrationID(u), err
}

// String returns the canonical lowercase text of a nonzero RegistrationID, and the empty string for the zero
// RegistrationID.
func (r RegistrationID) String() string { return formatID(uuid.UUID(r)) }

// IsZero reports whether r is the zero RegistrationID, the nil UUID, which names no registration.
func (r RegistrationID) IsZero() bool { return r == RegistrationID{} }

// ParseGenerationID parses the canonical text of a non-nil cluster generation UUID as ParseTableID parses a table's.
func ParseGenerationID(ctx context.Context, s string) (GenerationID, error) {
	u, err := parseID(ctx, "generation", s)
	return GenerationID(u), err
}

// String returns the canonical lowercase text of a nonzero GenerationID, and the empty string for the zero
// GenerationID.
func (g GenerationID) String() string { return formatID(uuid.UUID(g)) }

// IsZero reports whether g is the zero GenerationID, the nil UUID, which names no generation.
func (g GenerationID) IsZero() bool { return g == GenerationID{} }

// parseID parses a model ID at a caller boundary, keeping a done ctx's error retryable.
func parseID(ctx context.Context, kind, s string) (uuid.UUID, error) {
	if err := ctx.Err(); err != nil {
		return uuid.UUID{}, boundaryError(ctx, err)
	}
	u, ok := uuidtext.ParseID(s)
	if !ok {
		return uuid.UUID{}, errors.ErrInvalidArgument(ctx, fmt.Errorf("%s ID is not a canonical non-nil UUID", kind))
	}
	return u, nil
}

// canonicalUUID reports whether s is the canonical text of a non-nil UUID.
func canonicalUUID(s string) bool { return uuidtext.ValidID(s) }

// formatID formats a model ID: the zero ID, the nil UUID, names nothing and formats as the empty string.
func formatID(u uuid.UUID) string {
	if u == uuid.Nil() {
		return ""
	}
	return u.String()
}
