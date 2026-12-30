package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestChainDigest checks that catalog records supply exactly one lowercase SHA-256, with no partial result
// on corruption. A digest whose leading bytes are zero remains a valid value.
func TestChainDigest(t *testing.T) {
	t.Parallel()
	text := strings.Repeat("00", 31) + "ab"
	tests := []struct {
		name, text string
		wantErr    bool
	}{
		{"Success: leading zero bytes are retained", text, false},
		{"Error: a whole extra byte", text + "00", true},
		{"Error: partial final byte", text[:63], true},
		{"Error: noncanonical case", strings.ToUpper(text), true},
	}
	for _, test := range tests {
		got, err := digestOf(t.Context(), test.text)
		want := model.Digest{31: 0xab}
		if test.wantErr {
			want = model.Digest{}
		}
		if got != want || (err != nil) != test.wantErr || test.wantErr && kindOf(err) != errors.TypeCorruptMetadata {
			t.Errorf("%s: got %x, %v", test.name, got, err)
		}
	}
}
