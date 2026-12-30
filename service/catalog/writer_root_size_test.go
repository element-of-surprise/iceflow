package catalog

import (
	"crypto/sha256"
	"math"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestTerminalRootBytes compares the nested size substitution to independently populated and marshaled v1-shaped
// completion trees. Synthetic field lengths exercise encoding only, not validation of an allocation or admission.
func TestTerminalRootBytes(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name        string
		body, match uint32
		change      string
		wantErr     errors.Type
	}{
		{"Success: replace a padded terminal with a smaller receipt", 81, 19, "", 0},
		{"Success: enclosing prefixes grow without leaf prefix growth", 15902, 19, "", 0},
		{"Success: only the allocation crosses the next length-prefix boundary", 15240, 19, "", 0},
		{"Success: small terminal shrinks all three enclosing prefixes", 1, 19, "bare", 0},
		{"Success: exact root limit from a four-byte-prefix baseline", 1 << 21, 19, "boundary", 0},
		{"Success: a larger receipt changes enclosing length prefixes", 16384, 19, "", 0},
		{"Success: a receipt over the v1 root ceiling still has a measurable cost", slotLimit, 19, "", 0},
		{"Error: leaf fits portable limit but enclosing history does not", maxRecordBytes, math.MaxInt32 - maxRecordBytes - 85, "", errors.TypeUnsupportedOperation},
		{"Error: transaction has no allocation", 100, 19, "absent", errors.TypeUnsupportedOperation},
		{"Error: attempt has not begun", 100, 19, "empty", errors.TypeUnsupportedOperation},
		{"Error: existing terminal is not an allowance", 100, 19, "spent", errors.TypeUnsupportedOperation},
	}
	for _, test := range tests {
		tx := model.TransactionID("b")
		r := &dispatch.ScopeCells{Allocations: []*dispatch.CellAllocation{
			{Transaction: "a", Capacity: 127, FirstAttempt: &dispatch.FirstAttemptBegin{}},
			{Transaction: string(tx), Capacity: 129, FirstAttempt: &dispatch.FirstAttemptBegin{Reservation: &dispatch.RegistryReservation{}}},
		}}
		switch test.change {
		case "bare":
			r.Allocations[1].FirstAttempt.Reservation = nil
		case "absent":
			tx = "c"
		case "empty":
			r.Allocations[1].FirstAttempt = nil
		case "spent":
			r.Allocations[1].FirstAttempt.Terminal = &dispatch.AttemptTerminal{}
		}
		original := proto.CloneOf(r)
		got, err := terminalRootBytes(t.Context(), r, tx, test.body, test.match)
		if !proto.Equal(r, original) || (err != nil) != (test.wantErr != 0) || err != nil && (got != 0 || kindOf(err) != test.wantErr) {
			t.Errorf("%s: wrong size/refusal or mutated source: %d, %v", test.name, got, err)
			continue
		}
		if err != nil {
			continue
		}
		for _, a := range original.Allocations {
			a.FinalCharge = a.Capacity
			a.FirstAttempt.Observed = true
		}
		original.Allocations[0].FirstAttempt.Terminal = &dispatch.AttemptTerminal{Body: make([]byte, failureLimit)}
		f := original.Allocations[1].FirstAttempt
		if f.Reservation != nil {
			f.Reservation.Observed = true
			f.Reservation.Clear = &dispatch.RegistryClear{Sha256: make([]byte, clearLimit)}
		}
		b := make([]byte, test.body)
		h := sha256.Sum256(b)
		f.Terminal = &dispatch.AttemptTerminal{OperationId: uuid.New().String(), IfMatch: `"0123456789abcdef0"`, Body: b, Sha256: h[:], Observed: true}
		wire, err := proto.Marshal(original)
		if err != nil || len(f.Terminal.IfMatch) != int(test.match) || got != int64(len(wire)) {
			t.Errorf("%s: got %d bytes, serialized %d: %v", test.name, got, len(wire), err)
		}
		if test.change == "boundary" {
			// From this marshaled 2 MiB baseline the condition prefix gains four bytes and each of the
			// three enclosing prefixes gains one. All other bytes except the condition payload stay fixed.
			match := uint32(math.MaxInt32 - len(wire) + int(test.match) - 7)
			at, err := terminalRootBytes(t.Context(), r, tx, test.body, match)
			if err != nil || at != math.MaxInt32 {
				t.Errorf("%s: exact root ceiling: %d, %v", test.name, at, err)
			}
			over, err := terminalRootBytes(t.Context(), r, tx, test.body, match+1)
			if over != 0 || kindOf(err) != errors.TypeUnsupportedOperation {
				t.Errorf("%s: one byte beyond root ceiling: %d, %v", test.name, over, err)
			}
		}
	}
}
