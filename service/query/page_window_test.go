package query

import (
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// windowRows freezes one small binary column, including its type when there are no rows.
func windowRows(t *testing.T, values ...byte) model.Batch {
	t.Helper()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	b := &pb.Batch{Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "payload", Type: typ}}}}
	for _, v := range values {
		b.Rows = append(b.Rows, &pb.Row{Values: []*pb.Scalar{{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte{v}}}}})
	}
	rows, err := model.FreezeBatch(t.Context(), b)
	if err != nil {
		t.Fatal(err)
	}
	return rows
}

// windowError checks the caller-visible distinction between a stale request, an active fetch and a lost cursor.
func windowError(err error, typ errors.Type) bool {
	e, ok := errors.AsType[errors.Error](err)
	return ok && e.Type == typ
}

// TestPageWindowReplay sends out-of-order requests and loses a completed response. Retrying even the terminal
// page must not advance the producer or expose the previous delivery's mutable data.
func TestPageWindowReplay(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	rows, empty := windowRows(t, 7), windowRows(t)
	w, err := newPageWindow(ctx, 1, 128)
	if err != nil {
		t.Fatal(err)
	}
	count := 0
	next := func(context.Context) (model.Batch, bool, error) {
		count++
		if count == 1 {
			return rows, false, nil
		}
		return empty, true, nil
	}
	tests := []struct {
		name         string
		number       uint64
		calls        int
		wantErr, eof bool
	}{
		{"Error: skipped first page", 1, 0, true, false},
		{"Success: first delivery", 0, 1, false, false},
		{"Success: retry lost response", 0, 1, false, false},
		{"Error: skip successor", 2, 1, true, false},
		{"Success: acknowledge and produce EOF", 1, 2, false, true},
		{"Error: acknowledged page no longer replayable", 0, 2, true, false},
		{"Error: successor of EOF", 2, 2, true, false},
		{"Success: retry EOF", 1, 2, false, true},
	}
	for _, test := range tests {
		got, err := w.fetch(ctx, test.number, next)
		if count != test.calls || (err != nil) != test.wantErr {
			t.Fatal(test.name, count, err)
		}
		if test.wantErr {
			if got != (cursorPage{}) || !windowError(err, errors.TypeInvalidArgument) {
				t.Fatal(test.name, "wrong refusal", err)
			}
			continue
		}
		if got.number != test.number || got.eof != test.eof || got.eof && got.rows != empty {
			t.Fatal(test.name, "wrong retained page")
		}
		if !got.eof {
			delivery := got.rows.Wire()
			if delivery.Rows[0].Values[0].GetBinary()[0] != 7 {
				t.Fatal(test.name, "replay retained caller's mutation")
			}
			delivery.Rows[0].Values[0].GetBinary()[0] = 9
		}
	}
}

// TestPageWindowSchema requires each successor to retain the first page's ordered labels and types, even at EOF.
// Equal labels do not make differently typed positions interchangeable. A producer that advanced with a different
// schema cannot replay its earlier page.
func TestPageWindowSchema(t *testing.T) {
	t.Parallel()
	wire := windowRows(t, 3).Wire()
	integer := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_INT64}}
	wire.Schema.Columns = append(wire.Schema.Columns, &pb.ResultColumn{Label: "payload", Type: integer})
	wire.Rows[0].Values = append(wire.Rows[0].Values, &pb.Scalar{Type: integer, Value: &pb.Scalar_Integer{Integer: 3}})
	first, err := model.FreezeBatch(t.Context(), wire)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		edit    func([]*pb.ResultColumn)
		wantErr bool
	}{
		{"Success: independently frozen empty EOF", func([]*pb.ResultColumn) {}, false},
		{"Error: renamed column at EOF", func(c []*pb.ResultColumn) { c[0].Label = "other" }, true},
		{"Error: different type at EOF", func(c []*pb.ResultColumn) {
			c[0].Type = &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_STRING}}
		}, true},
		{"Error: reversed columns with identical labels at EOF", func(c []*pb.ResultColumn) {
			c[0], c[1] = c[1], c[0]
		}, true},
	} {
		end := first.Wire()
		end.Rows = nil
		test.edit(end.Schema.Columns)
		last, err := model.FreezeBatch(t.Context(), end)
		if err != nil {
			t.Fatal(test.name, err)
		}
		w, err := newPageWindow(t.Context(), 1, 128)
		if err != nil {
			t.Fatal(test.name, err)
		}
		if _, err := w.fetch(t.Context(), 0, func(context.Context) (model.Batch, bool, error) { return first, false, nil }); err != nil {
			t.Fatal(test.name, err)
		}
		next := func(context.Context) (model.Batch, bool, error) { return last, true, nil }
		got, err := w.fetch(t.Context(), 1, next)
		if test.wantErr {
			if got != (cursorPage{}) || !windowError(err, errors.TypeInvalidArgument) {
				t.Fatal(test.name, "schema change delivered or misclassified", err)
			}
			if _, err := w.fetch(t.Context(), 0, next); !windowError(err, errors.TypeCursorLost) {
				t.Fatal(test.name, "old page still replayable", err)
			}
		} else if err != nil || !got.eof || got.rows != last {
			t.Fatal(test.name, "matching EOF not delivered", err)
		}
	}
}

// TestPageWindowBounds measures an actual serialized response, not just its batch. Refusing a produced page
// loses the cursor because the source already advanced.
func TestPageWindowBounds(t *testing.T) {
	t.Parallel()
	b := windowRows(t, 1, 2)
	raw, err := (&pb.FetchCursorResponse{Batch: b.Wire(), Eof: true}).MarshalVT()
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name        string
		rows, bytes int
		wantErr     bool
	}{
		{"Success: exact encoded bytes and row count", 2, len(raw), false},
		{"Error: one byte short", 2, len(raw) - 1, true},
		{"Error: one row too many", 1, len(raw), true},
	} {
		w, err := newPageWindow(t.Context(), test.rows, int64(test.bytes))
		if err != nil {
			t.Fatal(test.name, err)
		}
		calls := 0
		next := func(context.Context) (model.Batch, bool, error) { calls++; return b, true, nil }
		got, err := w.fetch(t.Context(), 0, next)
		if test.wantErr {
			if got != (cursorPage{}) || !windowError(err, errors.TypeResourceExhausted) {
				t.Fatal(test.name, err)
			}
			if got, err := w.fetch(t.Context(), 0, next); got != (cursorPage{}) || !windowError(err, errors.TypeCursorLost) {
				t.Fatal(test.name, "did not lose failed production", err)
			}
		} else if err != nil || got.rows != b || !got.eof {
			t.Fatal(test.name, err)
		}
		if calls != 1 {
			t.Fatal(test.name, "reexecuted source")
		}
	}
}

// TestPageWindowNumberGrowth advances identical nonterminal batches through page 128, whose encoded number
// takes one more byte than page 127. A refused advance cannot replay the acknowledged page or rerun its source.
func TestPageWindowNumberGrowth(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	b := windowRows(t, 7)
	for _, test := range []struct {
		name    string
		budget  uint64
		wantErr bool
	}{
		{"Success: budget fits page 128", 128, false},
		{"Error: budget fits only the shorter page number", 127, true},
	} {
		raw, err := (&pb.FetchCursorResponse{Page: test.budget, Batch: b.Wire()}).MarshalVT()
		if err != nil {
			t.Fatal(test.name, err)
		}
		w, err := newPageWindow(ctx, 1, int64(len(raw)))
		if err != nil {
			t.Fatal(test.name, err)
		}
		calls := 0
		next := func(context.Context) (model.Batch, bool, error) { calls++; return b, false, nil }
		for n := range uint64(128) {
			if got, err := w.fetch(ctx, n, next); err != nil || got.number != n || got.rows != b {
				t.Fatalf("%s: page %d: %v", test.name, n, err)
			}
		}
		got, err := w.fetch(ctx, 128, next)
		if test.wantErr {
			if got != (cursorPage{}) || !windowError(err, errors.TypeResourceExhausted) {
				t.Fatalf("%s: page 128: %v, %v", test.name, got, err)
			}
			if got, err := w.fetch(ctx, 127, next); got != (cursorPage{}) || !windowError(err, errors.TypeCursorLost) {
				t.Fatalf("%s: acknowledged page still replayable: %v, %v", test.name, got, err)
			}
		} else {
			if err != nil || got.number != 128 || got.bytes != int64(len(raw)) || got.rows != b || got.eof {
				t.Fatalf("%s: page 128: %v, %v", test.name, got, err)
			}
			if replay, err := w.fetch(ctx, 128, next); err != nil || replay != got {
				t.Fatalf("%s: replay: %v, %v", test.name, replay, err)
			}
		}
		if calls != 129 {
			t.Fatalf("%s: source ran %d times, want 129", test.name, calls)
		}
	}
}

// TestPageWindowFailedAdvance contrasts a canceled request before admission with a failure after the source may
// have advanced. Only the former leaves the retained page usable; the latter returns the original error without rows.
func TestPageWindowFailedAdvance(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, err := newPageWindow(ctx, 1, 128)
	if err != nil {
		t.Fatal(err)
	}
	rows := windowRows(t, 3)
	fault := errors.New("page source failed after consuming input")
	calls := 0
	next := func(context.Context) (model.Batch, bool, error) {
		calls++
		if calls == 1 {
			return rows, false, nil
		}
		return rows, true, fault
	}
	first, err := w.fetch(ctx, 0, next)
	if err != nil || first.rows != rows {
		t.Fatal("first page not retained", err)
	}
	done, cancel := context.WithCancel(ctx)
	cancel()
	if p, err := w.fetch(done, 1, next); err != context.Canceled || p != (cursorPage{}) || calls != 1 {
		t.Fatal("canceled caller advanced producer", err)
	}
	if p, err := w.fetch(ctx, 0, next); err != nil || p != first || calls != 1 {
		t.Fatal("previous page lost before production", err)
	}
	if p, err := w.fetch(ctx, 1, next); err != fault || p != (cursorPage{}) || calls != 2 {
		t.Fatal("producer fault delivered rows or lost its error", err)
	}
	if p, err := w.fetch(ctx, 1, next); !windowError(err, errors.TypeCursorLost) || p != (cursorPage{}) || calls != 2 {
		t.Fatal("failed advancement was retried", err)
	}
}

// TestPageWindowCanceledResult checks error precedence when the producer cancels its caller before returning rows.
// A source fault survives cancellation, but cancellation discards a successful result before row-limit validation.
func TestPageWindowCanceledResult(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	first, oversized := windowRows(t, 1), windowRows(t, 2, 3)
	fault := errors.New("source failed after reading rows")
	for _, test := range []struct {
		name    string
		source  error
		wantErr error
	}{
		{"Error: fault wins over cancellation", fault, fault},
		{"Error: cancellation wins over row-limit refusal", nil, context.Canceled},
	} {
		w, err := newPageWindow(ctx, 1, 128)
		if err != nil {
			t.Fatal(test.name, err)
		}
		call, cancel := context.WithCancel(ctx)
		calls := 0
		next := func(context.Context) (model.Batch, bool, error) {
			calls++
			if calls == 1 {
				return first, false, nil
			}
			cancel()
			return oversized, true, test.source
		}
		if p, err := w.fetch(ctx, 0, next); err != nil || p.rows != first {
			cancel()
			t.Fatalf("%s: first page: %v", test.name, err)
		}
		p, err := w.fetch(call, 1, next)
		cancel()
		if p != (cursorPage{}) || err != test.wantErr {
			t.Fatalf("%s: got %v, %v; want no page and %v", test.name, p, err, test.wantErr)
		}
		for _, n := range []uint64{0, 1} {
			if p, err := w.fetch(ctx, n, next); !windowError(err, errors.TypeCursorLost) || p != (cursorPage{}) || calls != 2 {
				t.Fatalf("%s: page %d after cancellation: %v, %v, %d source calls", test.name, n, p, err, calls)
			}
		}
	}
}

// TestPageWindowBusy holds an advancing producer after caller cancellation. No other request can advance it
// or replay an older page; neither the acknowledged rows nor the canceled result should occupy the replay slot.
func TestPageWindowBusy(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	w, err := newPageWindow(ctx, 1, 128)
	if err != nil {
		t.Fatal(err)
	}
	rows := windowRows(t, 1)
	next := func(context.Context) (model.Batch, bool, error) { return rows, false, nil }
	if _, err := w.fetch(ctx, 0, next); err != nil {
		t.Fatal(err)
	}
	call, cancel := context.WithCancel(ctx)
	defer cancel()
	entered, release := make(chan struct{}), make(chan struct{})
	group := context.Pool(ctx).Default().Group()
	var got cursorPage
	var fetchErr error
	group.Go(ctx, func(context.Context) error {
		got, fetchErr = w.fetch(call, 1, func(context.Context) (model.Batch, bool, error) {
			close(entered)
			<-release
			return rows, true, nil
		})
		return nil
	})
	<-entered
	w.mu.Lock()
	retained := w.last.rows != (model.Batch{})
	w.mu.Unlock()
	if retained {
		t.Error("window retained acknowledged rows while successor production was blocked")
	}
	cancel()
	for _, n := range []uint64{0, 1} {
		if p, err := w.fetch(ctx, n, next); p != (cursorPage{}) || !windowError(err, errors.TypePreconditionFailed) {
			t.Error("overlapping call was not refused", n, err)
		}
	}
	close(release)
	if err := group.Wait(ctx); err != nil || fetchErr != context.Canceled || got != (cursorPage{}) {
		t.Fatal("canceled production delivered a page", err, fetchErr)
	}
	if p, err := w.fetch(ctx, 0, next); p != (cursorPage{}) || !windowError(err, errors.TypeCursorLost) {
		t.Fatal("previous page survived canceled advancement", err)
	}
}
