package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestPendingWriter balances the incremental writer grant against five ordinary logical requests, without
// using the scope's standing second-clear reserve. No provider is exercised.
func TestPendingWriter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name                string
		insert, new, ticket int64
		wantErr             bool
	}{
		{"Success: small admission retains distinct full-size cleanup envelopes", 504, 287, 301, false},
		{"Success: ticket already covers the largest clear", 504, 287, maxRecordBytes, false},
		{"Success: both admission writes at the catalog ceiling", maxRecordBytes, maxRecordBytes, 301, false},
		{"Error: no original ticket credit", 504, 287, 0, true},
		{"Error: excessive ticket credit cannot reduce the reserve", 504, 287, maxRecordBytes + 1, true},
		{"Error: empty insertion", 0, 287, 301, true},
		{"Error: unencodable new status", 504, maxRecordBytes + 1, 301, true},
	}
	for _, test := range tests {
		fp := writerFootprint{registryBytes: test.insert, statusBytes: test.new, ticketCredit: test.ticket}
		got, err := pendingWriter(t.Context(), fp)
		if (err != nil) != test.wantErr || err != nil && (got != (writerPending{}) || kindOf(err) != errors.TypeInvalidArgument) {
			t.Errorf("%s: wrong incremental sizing: %+v, %v", test.name, got, err)
			continue
		}
		if err != nil {
			continue
		}
		// v1 also holds the admitting body alongside attemptBudget. It remains charged on both sides.
		const admitting = 97
		before := int64(admitting) + attemptBudget + test.ticket
		bodies := []int64{test.insert, test.new, maxRecordBytes, maxRecordBytes, maxRecordBytes}
		want := int64(admitting)
		for _, n := range bodies {
			want += n
		}
		if before+got.bytes != want || 2+got.operations != uint32(len(bodies)) {
			t.Errorf("%s: combined room %d bytes/%d ops, want %d/%d", test.name, before+got.bytes, 2+got.operations, want, len(bodies))
		}
	}
}
