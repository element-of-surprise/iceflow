package catalog

import (
	"bytes"
	"runtime"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/encoding/protowire"
	"google.golang.org/protobuf/proto"
)

// completionFixture constructs the same wire-size fixture in its pending or fully projected form. It fills
// every v1 observation and both present and absent cleanup slots. These are size fixtures, not admissible records.
func completionFixture(pad []byte, final bool) *dispatch.ScopeCells {
	r := &dispatch.ScopeCells{
		Allocations: []*dispatch.CellAllocation{
			{Capacity: 16384},
			{Capacity: 128, FinalCharge: 97, FirstAttempt: &dispatch.FirstAttemptBegin{Observed: final, Body: pad,
				ReadAdmission: &dispatch.ReadAdmission{Body: pad, Observed: final}}},
			{Capacity: 129, FirstAttempt: &dispatch.FirstAttemptBegin{Observed: true, Body: pad,
				Reservation: &dispatch.RegistryReservation{Body: pad, Observed: final, Renewals: []*dispatch.TicketRenewal{
					{Body: pad, Observed: final}, {Body: pad, Observed: true}}}}},
			{Capacity: 130, FirstAttempt: &dispatch.FirstAttemptBegin{Observed: final,
				Terminal: &dispatch.AttemptTerminal{Body: pad, Observed: final}, Reservation: &dispatch.RegistryReservation{
					Observed: true, Clear: &dispatch.RegistryClear{OperationId: string(pad), Observed: final}}}},
		},
		Cursors: []*dispatch.CursorLease{
			{Body: pad, Observed: final, Renewals: []*dispatch.CursorRenewal{{Body: pad, Observed: final}}},
			{Observed: true, Release: &dispatch.CursorRelease{Body: pad, Observed: final}},
		},
		CursorRoots: []*dispatch.CursorRoots{{Body: pad, Observed: final, Intent: &dispatch.ReadCreate{Body: pad, Observed: final},
			Upload: &dispatch.ReadCreate{Body: pad, Observed: true}, Result: &dispatch.ReadCreate{Body: pad, Observed: final}}},
	}
	if final {
		r.Allocations[0].FinalCharge = 16384
		r.Allocations[2].FinalCharge = 129
		r.Allocations[3].FinalCharge = 130
		r.Allocations[1].FirstAttempt.Terminal = &dispatch.AttemptTerminal{Body: make([]byte, failureLimit)}
		r.Allocations[2].FirstAttempt.Terminal = &dispatch.AttemptTerminal{Body: make([]byte, failureLimit)}
		r.Allocations[2].FirstAttempt.Reservation.Clear = &dispatch.RegistryClear{Sha256: make([]byte, clearLimit)}
		r.Cursors[0].Release = &dispatch.CursorRelease{Body: make([]byte, cursorReleaseLimit)}
	}
	return r
}

// TestCompletionSize compares the projection with actual wire bytes, across changes in nested length prefixes.
// The input is not a completion tree and must not become one just because it was measured.
func TestCompletionSize(t *testing.T) {
	t.Parallel()
	for _, width := range []int{0, 27, 61, 121, 122, 123, 124, 125, 126, 127, 128, 5111, 8188, 16378, 16379, 16380, 16381, 16382, 16383, 16384} {
		pad := bytes.Repeat([]byte("x"), width)
		input := completionFixture(pad, false)
		old := proto.CloneOf(input)
		wire, err := proto.Marshal(completionFixture(pad, true))
		if err != nil {
			t.Fatal(err)
		}
		if got := completionSize(input); got != len(wire) || !proto.Equal(input, old) {
			t.Errorf("Success: payload width %d: projected %d bytes, encoded %d; input unchanged %t", width, got, len(wire), proto.Equal(input, old))
		}
	}
}

// TestCompletionSizeAllocation is serial because it samples process-wide allocations. Four projections of one
// near-limit body must not allocate a single additional body-sized buffer, let alone one clone per projection.
func TestCompletionSizeAllocation(t *testing.T) {
	const size = 768 * sizes.KiB
	r := &dispatch.ScopeCells{CursorRoots: []*dispatch.CursorRoots{{Body: make([]byte, size)}}}
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for range 4 {
		if completionSize(r) <= size {
			t.Fatal("projection omitted the payload or its enclosing fields")
		}
	}
	runtime.ReadMemStats(&after)
	if n := after.TotalAlloc - before.TotalAlloc; n >= size {
		t.Errorf("four projections allocated %d bytes for a %d-byte payload", n, size)
	}
}

// TestWriterHistoryNesting appends the proposed field as unknown bytes on a test-only projected attempt. The
// v1 loader must never accept this fixture; marshaling it independently exercises the allocation and root framing.
func TestWriterHistoryNesting(t *testing.T) {
	t.Parallel()
	for _, width := range []int{1, 126, 127, 128, 16383, 16384} {
		pad := bytes.Repeat([]byte{'x'}, width)
		input, final := completionFixture(pad, false), completionFixture(pad, true)
		a, b := input.Allocations[2], final.Allocations[2]
		a.Transaction, b.Transaction = "target", "target"
		w := protowire.AppendBytes(protowire.AppendTag(nil, 11, protowire.BytesType), pad)
		b.FirstAttempt.ProtoReflect().SetUnknown(w)
		raw, err := proto.Marshal(final)
		if err != nil {
			t.Fatal(err)
		}
		if got := projectedRoot(input, attemptSizing{tx: "target", history: int64(width)}); got != int64(len(raw)) {
			t.Errorf("Success: history width %d: projection %d, encoded %d", width, got, len(raw))
		}
	}
}
