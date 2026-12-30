package uuidtext

import "testing"

// TestParseValue checks the data and identity grammars against the same input, including the all-zero data value.
func TestParseValue(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, text    string
		valueOK, idOK bool
	}{
		{"Success: zero data value but not an identity", "00000000-0000-0000-0000-000000000000", true, false},
		{"Success: nonzero data value and identity", "abcdef12-3456-7890-1234-567890abcdef", true, true},
		{"Error: uppercase hex", "abcdef12-3456-7890-1234-567890abcdeF", false, false},
		{"Error: misplaced hyphen", "abcdef1-23456-7890-1234-567890abcdef", false, false},
		{"Error: compact spelling", "abcdef12345678901234567890abcdef", false, false},
	}
	for _, test := range tests {
		value, ok := ParseValue(test.text)
		id, idOK := ParseID(test.text)
		if ok != test.valueOK || idOK != test.idOK || ok && value.String() != test.text || idOK && id != value {
			t.Errorf("%s: value %v (%t), identity %v (%t)", test.name, value, ok, id, idOK)
		}
	}
}
