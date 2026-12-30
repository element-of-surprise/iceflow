package query

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/engine/duckdb"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// managerArgs supplies borrowed, unopened providers; none of these admission checks may invoke one.
func managerArgs() NewArgs {
	return NewArgs{Catalog: &catalog.Store{}, Policy: &authorize.Policy{}, Compiler: &compile.Compiler{},
		Engine: &duckdb.Factory{}, Tables: &tableio.Manager{}, RequestBytes: 16, Endpoint: "localhost:443",
		Incarnation: "00000000-0000-4000-8000-000000000001",
		Limits:      Limits{PerPrincipal: 1, PerInstance: 1, Rows: 1, Bytes: 16, Idle: time.Second, Lifetime: time.Second, CloseTimeout: time.Second}}
}

// TestManagerNew checks required providers and the relationships between local ceilings without external work.
func TestManagerNew(t *testing.T) {
	t.Parallel()
	for _, test := range []struct {
		name    string
		edit    func(*NewArgs)
		wantErr bool
	}{
		{"Success: exact capacity and lifetime", nil, false},
		{"Success: scoped IPv6 route", func(a *NewArgs) { a.Endpoint = "[fe80::1%en0]:443" }, false},
		{"Error: typed nil catalog", func(a *NewArgs) { a.Catalog = (*catalog.Store)(nil) }, true},
		{"Error: missing policy", func(a *NewArgs) { a.Policy = nil }, true},
		{"Error: missing compiler", func(a *NewArgs) { a.Compiler = nil }, true},
		{"Error: typed nil engine", func(a *NewArgs) { a.Engine = (*duckdb.Factory)(nil) }, true},
		{"Error: missing tables", func(a *NewArgs) { a.Tables = nil }, true},
		{"Error: unbounded request", func(a *NewArgs) { a.RequestBytes = 0 }, true},
		{"Error: unbounded principal", func(a *NewArgs) { a.Limits.PerPrincipal = 0 }, true},
		{"Error: principal exceeds instance", func(a *NewArgs) { a.Limits.PerPrincipal++ }, true},
		{"Error: zero page rows", func(a *NewArgs) { a.Limits.Rows = 0 }, true},
		{"Error: zero page bytes", func(a *NewArgs) { a.Limits.Bytes = 0 }, true},
		{"Error: zero idle", func(a *NewArgs) { a.Limits.Idle = 0 }, true},
		{"Error: idle exceeds lifetime", func(a *NewArgs) { a.Limits.Lifetime-- }, true},
		{"Error: no close timeout", func(a *NewArgs) { a.Limits.CloseTimeout = 0 }, true},
		{"Error: missing endpoint", func(a *NewArgs) { a.Endpoint = "" }, true},
		{"Error: wildcard IPv6 listener is not an advertised route", func(a *NewArgs) { a.Endpoint = "[::]:443" }, true},
		{"Error: ephemeral listener port", func(a *NewArgs) { a.Endpoint = "localhost:0" }, true},
		{"Error: host without a port", func(a *NewArgs) { a.Endpoint = "localhost" }, true},
		{"Error: nil process UUID", func(a *NewArgs) { a.Incarnation = "00000000-0000-0000-0000-000000000000" }, true},
		{"Error: uppercase process UUID", func(a *NewArgs) { a.Incarnation = "0000000A-0000-4000-8000-000000000001" }, true},
	} {
		args := managerArgs()
		if test.edit != nil {
			test.edit(&args)
		}
		m, err := New(t.Context(), args)
		if (err != nil) != test.wantErr || (m == nil) != test.wantErr {
			t.Error(test.name, err)
		}
	}
}

// TestManagerRequest checks the whole envelope's byte ceiling before an incomplete plan reaches cursor opening.
func TestManagerRequest(t *testing.T) {
	t.Parallel()
	ctx := auth.WithPrincipal(t.Context(), model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "reader"})
	open := &pb.OpenCursorRequest{Limits: &pb.PageLimits{Rows: 10, Bytes: 64}}
	stream := &pb.ExecuteQueryRequest{Query: open}
	for _, test := range []struct {
		name  string
		bytes int
		call  func(*Manager) error
	}{
		{"Error: page limits alone exceed opening bound", open.SizeVT() - 1, func(m *Manager) error { _, err := m.Open(ctx, open); return err }},
		{"Error: nested request fits but stream does not", open.SizeVT(), func(m *Manager) error {
			return m.Stream(ctx, stream, func(*pb.ExecuteQueryResponse) error { t.Fatal("unexpected page"); return nil })
		}},
	} {
		args := managerArgs()
		args.RequestBytes = int64(test.bytes)
		m, err := New(ctx, args)
		if err != nil {
			t.Fatal(err)
		}
		// ResourceExhausted, not a plan error, tells the caller to shrink the complete request.
		if err := test.call(m); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
			t.Error(test.name, err)
		}
	}
}

// TestManagerControl checks the external Fetch and Close envelopes without assuming a general cursor handle format.
// A valid envelope cannot establish a handle's existence or make its unimplemented release succeed.
func TestManagerControl(t *testing.T) {
	t.Parallel()
	ctx := auth.WithPrincipal(t.Context(), model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "reader"})
	const handle = "opaque"
	fetch := &pb.FetchCursorRequest{Handle: handle, Page: 128}
	closeReq := &pb.CloseCursorRequest{Handle: handle}
	badText := &pb.FetchCursorRequest{Handle: "\xff"}
	unknown := &pb.CloseCursorRequest{Handle: handle}
	unknown.ProtoReflect().SetUnknown([]byte{0x18, 1})
	tests := []struct {
		name string
		r    cursorControl
		max  int
		kind pb.ErrorKind
	}{
		{"Error: exact fetch fits but general cursors are unsupported", fetch, fetch.SizeVT(), pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: exact close fits but cannot release a general cursor", closeReq, closeReq.SizeVT(), pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION},
		{"Error: fetch page pushes request over ceiling", fetch, fetch.SizeVT() - 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: oversized close", closeReq, closeReq.SizeVT() - 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: missing fetch", (*pb.FetchCursorRequest)(nil), 16, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: unknown close field", unknown, unknown.SizeVT(), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: invalid UTF-8 is not an opaque protobuf string", badText, badText.SizeVT(), pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: byte ceiling precedes checking handle text", badText, badText.SizeVT() - 1, pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED},
		{"Error: empty close handle", &pb.CloseCursorRequest{}, 16, pb.ErrorKind_ERROR_KIND_CURSOR_LOST},
	}
	for _, test := range tests {
		a := managerArgs()
		a.RequestBytes = int64(test.max)
		m, err := New(ctx, a)
		if err != nil {
			t.Fatal(err)
		}
		switch r := test.r.(type) {
		case *pb.FetchCursorRequest:
			var page *pb.FetchCursorResponse
			page, err = m.Fetch(ctx, r)
			if page != nil {
				t.Fatal(test.name, "unexpected page")
			}
		case *pb.CloseCursorRequest:
			err = m.Close(ctx, r)
		}
		// Callers shrink an oversized envelope, repair malformed fields, or discard a lost handle.
		if errors.Details(err).GetKind() != test.kind {
			t.Error(test.name, err)
		}
	}
}

// TestManagerOpening refuses invalid contracts before a valid opening gets the general path's unsupported refusal.
func TestManagerOpening(t *testing.T) {
	t.Parallel()
	ctx := auth.WithPrincipal(t.Context(), model.Principal{Provider: "local", TenantID: "tenant", SubjectID: "reader"})
	args := managerArgs()
	args.RequestBytes = 1024
	m, err := New(ctx, args)
	if err != nil {
		t.Fatal(err)
	}
	q := &pb.QueryPlan{Select: []*pb.Projection{{Label: "n", Expression: &pb.Expression{Node: &pb.Expression_Call{
		Call: &pb.Call{Function: pb.Function_FUNCTION_COUNT}}}}}}
	if _, err := model.FreezeQuery(ctx, q); err != nil {
		t.Fatal("opening fixture requires a valid plan:", err)
	}
	tests := []struct {
		name     string
		deadline *timestamppb.Timestamp
		limits   *pb.PageLimits
		snapshot *pb.SnapshotSelection
	}{
		{"Error: no absolute deadline", nil, nil, nil},
		{"Error: invalid timestamp", &timestamppb.Timestamp{Nanos: -1}, nil, nil},
		{"Error: explicit limits omit rows", &timestamppb.Timestamp{}, &pb.PageLimits{Bytes: 16}, nil},
		{"Error: explicit limits omit bytes", &timestamppb.Timestamp{}, &pb.PageLimits{Rows: 1}, nil},
		{"Error: current false is not a request for the head", &timestamppb.Timestamp{}, nil,
			&pb.SnapshotSelection{Selection: &pb.SnapshotSelection_Current{Current: false}}},
		{"Error: malformed historical ID", &timestamppb.Timestamp{}, nil,
			&pb.SnapshotSelection{Selection: &pb.SnapshotSelection_SnapshotId{SnapshotId: "history"}}},
	}
	for _, test := range tests {
		r := &pb.OpenCursorRequest{Plan: q, Deadline: test.deadline, Limits: test.limits, Snapshot: test.snapshot}
		out, err := m.Open(ctx, r)
		// InvalidArgument asks the caller to repair the envelope, not retry opening against another server.
		if out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: open: %v, %v", test.name, out, err)
		}
		err = m.Stream(ctx, &pb.ExecuteQueryRequest{Query: r}, func(*pb.ExecuteQueryResponse) error {
			t.Fatal("invalid opening delivered a page")
			return nil
		})
		if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT {
			t.Errorf("%s: stream: %v", test.name, err)
		}
	}
	r := &pb.OpenCursorRequest{Plan: q, Deadline: timestamppb.Now()}
	out, err := m.Open(ctx, r)
	if out != nil || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || !errors.Is(err, errors.ErrPermanent) {
		t.Fatal("valid general opening must refuse without a handle", out, err)
	}
	err = m.Stream(ctx, &pb.ExecuteQueryRequest{Query: r}, func(*pb.ExecuteQueryResponse) error {
		t.Fatal("unsupported general stream delivered a page")
		return nil
	})
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_UNSUPPORTED_OPERATION || !errors.Is(err, errors.ErrPermanent) {
		t.Fatal("valid general stream must not be retried", err)
	}
}

// heldPrincipal delays the authenticated principal lookup of one admitted Open until explicitly released.
type heldPrincipal struct {
	context.Context
	entered, release chan struct{}
}

// Value passes through all values, blocking only the principal lookup that follows admission.
func (c heldPrincipal) Value(key any) any {
	v := c.Context.Value(key)
	if _, ok := v.(model.Principal); ok {
		close(c.entered)
		<-c.release
	}
	return v
}

// TestManagerShutdown holds an actual opening call across shutdown on a copy and checks all admission paths.
func TestManagerShutdown(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	m, err := New(ctx, managerArgs())
	if err != nil {
		t.Fatal(err)
	}
	other := *m
	call := heldPrincipal{auth.WithPrincipal(ctx, model.Principal{Provider: "local", TenantID: "t", SubjectID: "s"}), make(chan struct{}), make(chan struct{})}
	jobs := context.Pool(ctx).Default().Group()
	jobs.Go(ctx, func(context.Context) error {
		_, err := m.Open(call, &pb.OpenCursorRequest{})
		if !errors.Is(err, context.Canceled) {
			return errors.New("shutdown did not cancel admitted open")
		}
		return nil
	})
	<-call.entered
	wait, cancel := context.WithTimeout(ctx, 10*time.Millisecond)
	defer cancel()
	if err := other.Shutdown(wait); !errors.Is(err, context.DeadlineExceeded) {
		t.Errorf("shutdown did not wait for held opening: %v", err)
	}
	for _, invoke := range []func() error{
		func() error { _, err := m.Open(ctx, nil); return err },
		func() error { _, err := m.Fetch(ctx, nil); return err },
		func() error { return m.Close(ctx, nil) },
		func() error { return m.Stream(ctx, nil, nil) },
	} {
		// Closed admission is retryable elsewhere and must precede malformed request and principal refusals.
		if err := invoke(); errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE {
			t.Errorf("closed admission: %v", err)
		}
	}
	close(call.release)
	if err := errors.Join(m.Shutdown(ctx), jobs.Wait(ctx)); err != nil {
		t.Fatal(err)
	}
}
