package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestRetainedWriter isolates the size arithmetic and input refusals from the validated Store-shaped fixtures.
// The synthetic peaks ensure a larger later target, if supplied, cannot be ignored or charged to the status.
func TestRetainedWriter(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name, change string
		wantRegistry int64
		wantErr      bool
	}{
		{"Success: insertion peak", "", 80, false},
		{"Success: writer-only removal peak", "remove", 81, false},
		{"Success: separate clearance peak", "clear", 83, false},
		{"Success: combined removal peak", "combined", 84, false},
		{"Error: growth cannot create registry credit", "negative", 0, true},
		{"Error: registry predecessor must be nonempty", "noRegistryPrior", 0, true},
		{"Error: NEW cannot increase unspent status credit", "status", 0, true},
		{"Error: admitting predecessor must be nonempty", "noStatusPrior", 0, true},
		{"Error: predecessor must be the charged ticket length", "ticket", 0, true},
		{"Error: oversized insertion", "bigRegistry", 0, true},
		{"Error: oversized NEW", "bigStatus", 0, true},
		{"Error: oversized removal", "bigRemove", 0, true},
		{"Error: oversized clearance", "bigClear", 0, true},
		{"Error: oversized combined removal", "bigCombined", 0, true},
		{"Error: empty removal", "emptyRemove", 0, true},
		{"Error: empty clearance", "emptyClear", 0, true},
		{"Error: empty combined removal", "emptyCombined", 0, true},
		{"Error: canceled sizing cannot report reusable credit", "canceled", 0, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		w := writerFootprint{registryBytes: 300, registryGrowth: 80, ticketCredit: 220, statusBytes: 200, statusGrowth: 50,
			cleanup: writerCleanupSize{remove: 221, clear: 90, combined: 89}}
		switch test.change {
		case "remove":
			w.cleanup.remove = 301
		case "clear":
			w.cleanup.clear = 303
		case "combined":
			w.cleanup.combined = 304
		case "negative":
			w.registryGrowth, w.ticketCredit = -1, w.registryBytes+1
		case "noRegistryPrior":
			w.registryGrowth, w.ticketCredit = w.registryBytes, 0
		case "status":
			w.statusGrowth = -1
		case "noStatusPrior":
			w.statusGrowth = w.statusBytes
		case "ticket":
			w.ticketCredit--
		case "bigRegistry":
			w.registryBytes = maxRecordBytes + 1
			w.ticketCredit = w.registryBytes - w.registryGrowth
		case "bigStatus":
			w.statusBytes = maxRecordBytes + 1
		case "bigRemove":
			w.cleanup.remove = maxRecordBytes + 1
		case "bigClear":
			w.cleanup.clear = maxRecordBytes + 1
		case "bigCombined":
			w.cleanup.combined = maxRecordBytes + 1
		case "emptyRemove":
			w.cleanup.remove = 0
		case "emptyClear":
			w.cleanup.clear = 0
		case "emptyCombined":
			w.cleanup.combined = 0
		case "canceled":
			stopped, cancel := context.WithCancel(ctx)
			cancel()
			ctx = stopped
		}
		got, err := retainedWriter(ctx, w)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: unexpected error: %v", test.name, err)
			continue
		}
		if err != nil {
			if got != (writerRetained{}) || (ctx.Err() != nil && !errors.Is(err, ctx.Err())) ||
				ctx.Err() == nil && kindOf(err) != errors.TypeInvalidArgument {
				t.Errorf("%s: expected no usable estimate: %+v, %v", test.name, got, err)
			}
			continue
		}
		if got.registryNeed != test.wantRegistry || got.statusCreditAfterNEW != attemptBudget-50 {
			t.Errorf("%s: estimated %+v", test.name, got)
		}
	}
}
