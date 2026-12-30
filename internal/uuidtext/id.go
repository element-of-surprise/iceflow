// Package uuidtext checks canonical UUID spellings for Iceflow identities and UUID-typed table values.
package uuidtext

import "uuid"

// ParseValue accepts 32 lowercase hex digits and four hyphens, including the all-zero table value.
// At this length uuid.Parse checks every digit and hyphen position but accepts uppercase hex as well.
func ParseValue(s string) (uuid.UUID, bool) {
	if len(s) != 36 {
		return uuid.UUID{}, false
	}
	u, err := uuid.Parse(s)
	if err != nil {
		return uuid.UUID{}, false
	}
	for i := range len(s) {
		if s[i] >= 'A' && s[i] <= 'F' {
			return uuid.UUID{}, false
		}
	}
	return u, true
}

// ParseID accepts the canonical spelling of a nonzero identity, without imposing a version or variant.
func ParseID(s string) (uuid.UUID, bool) {
	u, ok := ParseValue(s)
	return u, ok && u != uuid.Nil()
}

// ValidID reports whether s is a canonical non-nil UUID, without imposing a version or variant.
func ValidID(s string) bool {
	_, ok := ParseID(s)
	return ok
}
