package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"google.golang.org/protobuf/proto"
)

// TestPendingWriterSchedules spends logical slots in fixed first-writer fixtures. The model assumes observations
// and target fences supplied by each schedule. A winning NEW can release the competing failure's envelope
// only while that failure owns it, never after the admitted terminal takes it. This is not a dispatcher.
func TestPendingWriterSchedules(t *testing.T) {
	t.Parallel()
	const insert, newBody, admitting, ticket = 504, 287, 97, 301
	r := &dispatch.ScopeCells{Capacity: 8 * maxRecordBytes, PendingOperations: proto.Uint32(6),
		PendingBytes: proto.Int64(admitting + insert + newBody + 4*maxRecordBytes), Allocations: []*dispatch.CellAllocation{{
			FinalCharge: 100, FirstAttempt: &dispatch.FirstAttemptBegin{Observed: true, Body: make([]byte, admitting),
				Reservation: &dispatch.RegistryReservation{Observed: true, Body: make([]byte, ticket)}},
		}}}
	totalOps, totalBytes := pendingLimits(r)
	// This fixture has two existing envelopes: the first attempt and the installed ticket.
	freeOps, freeBytes := totalOps-2, totalBytes-int64(len(r.Allocations[0].FirstAttempt.Body)+len(r.Allocations[0].FirstAttempt.Reservation.Body))-attemptBudget
	writer, err := pendingWriter(t.Context(), writerFootprint{registryBytes: insert, statusBytes: newBody, ticketCredit: ticket})
	if err != nil {
		t.Fatal(err)
	}
	recovery := scopeRecoveryPending()
	if freeOps != writer.operations+recovery.operations || freeBytes != writer.bytes+recovery.bytes {
		t.Fatal("ordinary writer room must fit only after withholding the full scope reserve")
	}
	tests := []struct {
		name, steps, refused string
	}{
		{"Success: separate removal and clearance", "insert landed new observed terminal ended remove removed clear", ""},
		{"Success: combined removal spends first clear", "insert landed new observed terminal ended combined", ""},
		{"Success: admission failure spends admitting ETag before NEW", "insert landed new failure failed combined", ""},
		{"Success: NEW wins and fences the failed admission before transfer", "insert landed new failure observed fenced terminal ended combined", ""},
		{"Success: failure owns the terminal slot even if NEW was sent last", "insert landed failure new observed fenced terminal ended combined", ""},
		{"Success: failure can win with NEW sent last", "insert landed failure new failed combined", ""},
		{"Success: transferred envelope exactly funds separate cleanup", "insert landed new failure observed fenced terminal ended remove removed clear", ""},
		{"Success: transferred envelope exactly funds cleanup with NEW sent last", "insert landed failure new observed fenced terminal ended remove removed clear", ""},
		{"Success: recovery uses a separate envelope for a stranded first clear", "insert landed new observed terminal ended remove removed clear recover confirmed", ""},
		{"Error: no competing cleanup while insertion is ambiguous", "insert failure failed combined", "combined"},
		{"Error: unresolved admission failure blocks transfer", "insert landed new failure observed terminal", "terminal"},
		{"Error: a terminal cannot fence itself to regain its envelope", "insert landed new observed terminal fenced", "fenced"},
		{"Error: proof cannot refund the admitted terminal after transfer", "insert landed new failure observed fenced terminal fenced", "fenced"},
		{"Error: a fenced admission failure cannot subsequently end the attempt", "insert landed new failure observed fenced failed", "failed"},
		{"Error: failure cannot end an attempt after NEW wins even before transfer", "insert landed new failure observed failed", "failed"},
		{"Error: transfer needs a confirmed NEW", "insert landed new failure fenced", "fenced"},
		{"Error: failure cannot consume the freed slot after transfer", "insert landed failure new observed fenced failure", "failure"},
		{"Error: late observation of NEW conflicts with observed failure", "insert landed new failure failed observed", "observed"},
		{"Error: NEW needs observed insertion", "insert new", "new"},
		{"Error: no NEW enrollment after an observed admission failure", "insert landed failure failed new", "new"},
		{"Error: unresolved writer removal blocks combined removal", "insert landed new observed terminal ended remove combined", "combined"},
		{"Error: unresolved writer removal blocks ticket-only clear", "insert landed new observed terminal ended remove clear", "clear"},
		{"Error: unresolved combined removal blocks writer-only removal", "insert landed new observed terminal ended combined remove", "remove"},
		{"Error: stuck combined removal is not a ticket-only recovery clear", "insert landed new observed terminal ended combined recover", "recover"},
		{"Error: no second clear after a confirmed first clear", "insert landed new observed terminal ended remove removed clear cleared recover", "recover"},
		{"Error: second clear cannot use a different condition", "insert landed new observed terminal ended remove removed clear other-version", "other-version"},
		{"Error: second clear cannot use different target bytes", "insert landed new observed terminal ended remove removed clear other-body", "other-body"},
		{"Error: unobserved terminal cannot release registration", "insert landed new observed terminal combined", "combined"},
		{"Error: no post-insertion renewal grant", "insert landed renew", "renew"},
		{"Error: combined removal already consumed the first clear slot", "insert landed new observed terminal ended combined clear", "clear"},
	}
	for _, test := range tests {
		// In the first plane each slot may fund one send. Only a proved losing admission-failure can transfer
		// its envelope. In the second plane recovery alone can spend the standing reserve.
		owner := map[string]string{}
		ordinary := writerPending{operations: totalOps - freeOps + writer.operations, bytes: totalBytes - freeBytes + writer.bytes - admitting}
		standing := recovery
		insertLanded, newObserved, ended, removed := false, false, false, false
		var first struct{ version, body string }
		lastRegistry := ""
		refused := ""
		steps := strings.Fields(test.steps)
		for i, event := range steps {
			slot, n, budget := event, int64(maxRecordBytes), &ordinary
			allowed := true
			switch event {
			case "insert":
				n = insert
			case "landed":
				if lastRegistry != "insert" || insertLanded {
					t.Fatalf("%s: no unobserved insertion", test.name)
				}
				insertLanded = true
				continue
			case "new":
				allowed, n = insertLanded && !ended, newBody
			case "failure":
				slot, allowed = "terminal", !newObserved
			case "failed", "ended":
				if event == "failed" && (owner["terminal"] != "failure" || newObserved) || event == "ended" && owner["terminal"] != "terminal" || ended {
					allowed = false
					break
				}
				ended = true
				continue
			case "observed":
				if owner["new"] == "" || newObserved || ended {
					allowed = false
					break
				}
				newObserved = true
				continue
			case "fenced":
				if !newObserved || owner["terminal"] != "failure" {
					allowed = false
					break
				}
				delete(owner, "terminal")
				ordinary.operations++
				ordinary.bytes += maxRecordBytes
				continue
			case "terminal":
				allowed = newObserved
			case "remove", "combined", "clear":
				allowed = insertLanded && ended && owner["clear"] == ""
				if event != "remove" {
					slot = "clear"
					allowed = allowed && (event == "clear" && removed || event == "combined" && owner["remove"] == "")
				}
			case "removed":
				if lastRegistry != "remove" || removed {
					t.Fatalf("%s: no unresolved writer-only removal", test.name)
				}
				removed = true
				continue
			case "cleared":
				if lastRegistry != "clear" {
					t.Fatalf("%s: no unresolved first clear", test.name)
				}
				lastRegistry = "cleared"
				continue
			case "recover", "other-version", "other-body":
				version, body := "after-writer-removal", "ticket-removed"
				if event == "other-version" {
					version = "later-version"
				}
				if event == "other-body" {
					body = "unrelated-change"
				}
				slot, budget = "recover", &standing
				allowed = lastRegistry == "clear" && first.version == version && first.body == body
			case "confirmed":
				if lastRegistry != "recover" || owner["recover"] == "" {
					t.Fatalf("%s: invalid verified clearing fixture", test.name)
				}
				// Both sends are joined by assumed verified evidence. Replenish the standing reserve only.
				standing.operations++
				standing.bytes += maxRecordBytes
				lastRegistry = "confirmed"
				continue
			case "renew":
				allowed = false
			default:
				t.Fatalf("%s: unknown event %s", test.name, event)
			}
			if !allowed || owner[slot] != "" || budget.operations == 0 || budget.bytes < n {
				refused = event
				if i != len(steps)-1 {
					t.Fatalf("%s: refused %q before final event", test.name, event)
				}
				break
			}
			owner[slot] = event
			budget.operations--
			budget.bytes -= n
			switch event {
			case "insert", "remove", "combined", "clear", "recover":
				lastRegistry = event
			}
			if event == "clear" {
				first.version, first.body = "after-writer-removal", "ticket-removed"
			}
		}
		if refused == "" && removed && owner["clear"] == "clear" && ordinary != (writerPending{}) {
			t.Errorf("%s: completed separate cleanup left ordinary budget %+v", test.name, ordinary)
		}
		if refused != test.refused || standing != recovery {
			t.Errorf("%s: refused %q, standing reserve %+v", test.name, refused, standing)
		}
	}
}
