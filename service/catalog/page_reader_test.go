package catalog_test

import (
	"maps"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query"
	"go.opentelemetry.io/otel/attribute"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// fetchRows returns a frozen single-row fixture, not a result of a native query.
func fetchRows(t *testing.T) model.Batch {
	t.Helper()
	typ := &pb.DataType{Kind: &pb.DataType_Primitive{Primitive: pb.PrimitiveType_PRIMITIVE_TYPE_BINARY}}
	s := &pb.Scalar{Type: typ, Value: &pb.Scalar_Binary{Binary: []byte{7}}}
	b, err := model.FreezeBatch(t.Context(), &pb.Batch{
		Schema: &pb.ResultSchema{Columns: []*pb.ResultColumn{{Label: "value", Type: typ}}},
		Rows:   []*pb.Row{{Values: []*pb.Scalar{s}}},
	})
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestProtectedPageBatch pages three ordered values across a lost response. Every page is independently
// admitted, and a refusal neither consumes a row nor counts as a selection. Only replay adds the encoded reply size;
// all calls, including refusals, contribute to local fetch duration. The caller trace distinguishes selection of
// the terminal page from its replay without exposing the page, cursor or caller.
func TestProtectedPageBatch(t *testing.T) {
	t.Parallel()
	metrics := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(metrics))
	ctx := context.SetMeterProvider(t.Context(), provider)
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	ctx, span := traces.Tracer("fixture").Start(ctx, "fetch")
	t.Cleanup(func() {
		cleanup := context.WithoutCancel(ctx)
		if err := errors.Join(provider.Shutdown(cleanup), traces.Shutdown(cleanup)); err != nil {
			t.Error(err)
		}
	})
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	root := ptProtect(t, p, args, len(e.head), 1)
	w := fetchRows(t).Wire()
	for _, v := range []byte{8, 9} {
		row := w.Rows[0].CloneVT()
		row.Values[0].GetBinary()[0] = v
		w.Rows = append(w.Rows, row)
	}
	b, err := model.FreezeBatch(ctx, w)
	if err != nil {
		t.Fatal(err)
	}
	reader, err := query.NewBatchPageReader(ctx, root, b, 2, 1024)
	if err != nil {
		t.Fatal(err)
	}
	cred := e.access.credential(args.Principal)
	other := e.access.credential(newTestPrincipal())
	var wantReplay int64
	var previous *pb.FetchCursorResponse
	for _, test := range []struct {
		page         uint64
		foreign, eof bool
		want         []byte
	}{
		{0, false, false, []byte{7, 8}},
		{0, true, false, nil},
		{0, false, false, []byte{7, 8}},
		{0, false, false, []byte{7, 8}},
		{1, true, false, nil},
		{1, false, true, []byte{9}},
		{1, false, true, []byte{9}},
	} {
		c := cred
		if test.foreign {
			c = other
		}
		got, err := reader.Fetch(ctx, c, test.page)
		if test.foreign {
			if got != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatal("wrong-principal refusal", err)
			}
			continue
		}
		if err != nil || got.Page != test.page || got.Eof != test.eof {
			t.Fatal("wrong page or EOF", test.page, err)
		}
		var values []byte
		for _, row := range got.Batch.Rows {
			values = append(values, row.Values[0].GetBinary()...)
		}
		if !slices.Equal(values, test.want) {
			t.Fatalf("page %d: got %v, want %v", test.page, values, test.want)
		}
		if previous != nil && previous.Page == got.Page {
			wantReplay += int64(got.SizeVT())
		}
		previous = got
	}
	ended, cancel := context.WithCancel(ctx)
	cancel()
	if got, err := reader.Fetch(ended, cred, 1); got != nil || !errors.Is(err, context.Canceled) {
		t.Fatal("canceled replay", got, err)
	}
	var data metricdata.ResourceMetrics
	if err := metrics.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	var replay int64
	var timed uint64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "iceflow.cursor.fetch.duration" {
				h, ok := m.Data.(metricdata.Histogram[float64])
				if !ok || m.Unit != "s" || len(h.DataPoints) != 1 || h.DataPoints[0].Attributes.Len() != 0 {
					t.Fatal("unexpected fetch duration histogram", m)
				}
				timed = h.DataPoints[0].Count
			}
			if m.Name == "iceflow.cursor.replay_bytes" {
				sum, ok := m.Data.(metricdata.Sum[int64])
				if !ok || m.Unit != "By" || !sum.IsMonotonic || len(sum.DataPoints) != 1 || sum.DataPoints[0].Attributes.Len() != 0 {
					t.Fatal("unexpected replay byte counter", m)
				}
				replay = sum.DataPoints[0].Value
			}
			if m.Name != "iceflow.cursor.page_selections" {
				continue
			}
			for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
				source, ok := point.Attributes.Value("source")
				if !ok || point.Attributes.Len() != 1 {
					t.Fatal("unexpected page selection attributes", point.Attributes)
				}
				got[source.AsString()] += point.Value
			}
		}
	}
	if !maps.Equal(got, map[string]int64{"fresh": 2, "replay": 3}) {
		t.Fatal("wrong selection counts", got)
	}
	if replay != wantReplay {
		t.Fatalf("replay bytes %d, want encoded replies totaling %d", replay, wantReplay)
	}
	if timed != 8 {
		t.Fatalf("timed %d fetches, want five page selections and three refusals", timed)
	}
	span.End()
	type selection struct {
		source string
		eof    bool
	}
	var selected []selection
	for _, event := range recorder.Ended()[0].Events() {
		if event.Name != "iceflow.cursor.page_selected" {
			continue
		}
		attrs := attribute.NewSet(event.Attributes...)
		source, okSource := attrs.Value("source")
		eof, okEOF := attrs.Value("eof")
		if !okSource || !okEOF || len(event.Attributes) != 2 || source.Type() != attribute.STRING || eof.Type() != attribute.BOOL {
			t.Fatal("unexpected cursor selection attributes", event.Attributes)
		}
		selected = append(selected, selection{source.AsString(), eof.AsBool()})
	}
	want := []selection{{"fresh", false}, {"replay", false}, {"replay", false}, {"fresh", true}, {"replay", true}}
	if !slices.Equal(selected, want) {
		t.Fatalf("page selection trace %v, want %v", selected, want)
	}
}

// TestProtectedPageCanceledSource checks which failure a caller sees when its source returns an unusable page.
// A canceled success is discarded before classification; a producer error survives cancellation. Neither is replayable.
func TestProtectedPageCanceledSource(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	root := ptProtect(t, p, args, len(e.head), 1)
	cred := e.access.credential(args.Principal)
	fault := errors.New("page source stopped after consuming input")
	rows := fetchRows(t)
	for _, test := range []struct {
		name    string
		cancel  bool
		batch   model.Batch
		source  error
		wantErr error
	}{
		{"Success: live source delivers EOF", false, rows, nil, nil},
		{"Error: canceled success without a batch", true, model.Batch{}, nil, context.Canceled},
		{"Error: canceled source returns its own fault", true, model.Batch{}, fault, fault},
	} {
		call, cancel := context.WithCancel(ctx)
		calls := 0
		reader, err := query.NewPageReader(ctx, query.PageReaderArgs{Root: root, Rows: 1, Bytes: 128,
			Next: func(context.Context) (model.Batch, bool, error) {
				calls++
				if test.cancel {
					cancel()
				}
				return test.batch, true, test.source
			}})
		if err != nil {
			cancel()
			t.Fatal(test.name, err)
		}
		page, err := reader.Fetch(call, cred, 0)
		cancel()
		if !errors.Is(err, test.wantErr) || (page == nil) != (test.wantErr != nil) || calls != 1 {
			t.Fatal(test.name, page, err)
		}
		if test.wantErr != nil {
			if page, err := reader.Fetch(ctx, cred, 0); page != nil || fakeTypeOf(err) != errors.TypeCursorLost || calls != 1 {
				t.Fatal(test.name, "retried failed production", page, err)
			}
		}
	}
}

// TestProtectedPageReplay checks current authorization and durable renewal even for the retained EOF page.
// Neither a different authenticated reader nor the original principal after withdrawal can receive it.
func TestProtectedPageReplay(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	root := ptProtect(t, p, args, len(e.head), 1)
	cred := e.access.credential(args.Principal)
	rows := fetchRows(t)
	calls := 0
	reader, err := query.NewPageReader(ctx, query.PageReaderArgs{Root: root, Rows: 1, Bytes: 128,
		Next: func(context.Context) (model.Batch, bool, error) { calls++; return rows, true, nil }})
	if err != nil {
		t.Fatal(err)
	}
	for i := 0; i < 2; i++ {
		mark, rev := len(e.access.calls()), ptRevision(t, e)
		page, err := reader.Fetch(ctx, cred, 0)
		if err != nil || page == nil || !page.Eof || page.Page != 0 || !page.Batch.EqualVT(rows.Wire()) || calls != 1 {
			t.Fatal("wrong response or reexecuted source", i, err)
		}
		if !slices.Equal(ptOps(e.access.calls()[mark:]), []string{"authenticate", "read"}) || ptRevision(t, e) <= rev {
			t.Fatal("page did not independently authenticate and renew", i)
		}
		page.Batch.Rows[0].Values[0].GetBinary()[0] = 9
	}
	other := newTestPrincipal()
	e.access.policy.allow(other, "read")
	if page, err := reader.Fetch(ctx, e.access.credential(other), 0); page != nil || fakeTypeOf(err) != errors.TypeUnauthorized {
		t.Fatal("foreign credential received EOF", err)
	}
	e.access.policy.revoke(args.Principal)
	if page, err := reader.Fetch(ctx, cred, 0); page != nil || fakeTypeOf(err) != errors.TypeUnauthorized || calls != 1 {
		t.Fatal("revoked credential received EOF or advanced", err)
	}
}

// TestProtectedPageClose holds a source after root cancellation. A copy cannot enter a competing fetch, and
// the root cannot release the registration before the original source returns.
func TestProtectedPageClose(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	root := ptProtect(t, p, args, len(e.head), 2)
	cred := e.access.credential(args.Principal)
	rows := fetchRows(t)
	started, signaled, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	reader, err := query.NewPageReader(ctx, query.PageReaderArgs{Root: root, Rows: 1, Bytes: 128,
		Next: func(call context.Context) (model.Batch, bool, error) {
			close(started)
			<-call.Done()
			close(signaled)
			<-release
			return rows, true, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	alias := *reader
	g := context.Pool(ctx).Default().Group()
	var got *pb.FetchCursorResponse
	var fetchErr error
	finished := make(chan struct{})
	g.Go(ctx, func(context.Context) error {
		defer close(finished)
		got, fetchErr = reader.Fetch(ctx, cred, 0)
		return nil
	})
	select {
	case <-started:
	case <-finished:
		t.Fatal("fetch stopped before source", fetchErr)
	}
	mark, rev := len(e.access.calls()), ptRevision(t, e)
	if page, err := alias.Fetch(ctx, cred, 0); page != nil || fakeTypeOf(err) != errors.TypePreconditionFailed || len(e.access.calls()) != mark || ptRevision(t, e) != rev {
		t.Error("overlapping fetch reached admission", err)
	}
	wait, cancel := context.WithCancel(ctx)
	cancel()
	if err := root.Close(wait); fakeTypeOf(err) != errors.TypeCanceled {
		t.Error("close returned while producer held the lease", err)
	}
	<-signaled
	if _, live := ptRegistrations(t, e); live != 1 {
		t.Error("registration released early")
	}
	close(release)
	if err := g.Wait(ctx); err != nil || got != nil || fakeTypeOf(fetchErr) != errors.TypePreconditionFailed {
		t.Fatal("late source result escaped shutdown", err, fetchErr)
	}
	if err := root.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, live := ptRegistrations(t, e); live != 0 {
		t.Fatal("registration still live after source joined")
	}
}

// TestProtectedPageExpiry advances the store clock, not the machine clock, during production. A second renewal
// keeps the registration alive but cannot rescue the original page or permit reexecution after it failed.
func TestProtectedPageExpiry(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	e := newGGEnv(t, ggOptions{})
	p := e.open()
	ggObserve(t, e, p)
	args := ptCursor(e)
	root := ptProtect(t, p, args, len(e.head), 2)
	cred := e.access.credential(args.Principal)
	rows := fetchRows(t)
	calls := 0
	reader, err := query.NewPageReader(ctx, query.PageReaderArgs{Root: root, Rows: 1, Bytes: 128,
		Next: func(call context.Context) (model.Batch, bool, error) {
			calls++
			e.fb.clock.Advance(30 * time.Second)
			l, err := root.BorrowPage(call, cred)
			if err != nil {
				return model.Batch{}, false, err
			}
			l.Close()
			e.fb.clock.Advance(35 * time.Second)
			return rows, true, nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	if page, err := reader.Fetch(ctx, cred, 0); page != nil || fakeTypeOf(err) != errors.TypeTemporaryUnavailable {
		t.Fatal("returned rows from a lapsed page", err)
	}
	if page, err := reader.Fetch(ctx, cred, 0); page != nil || fakeTypeOf(err) != errors.TypeCursorLost || calls != 1 {
		t.Fatal("reexecuted or retained a failed page", err)
	}
}
