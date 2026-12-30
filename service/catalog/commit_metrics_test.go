package catalog_test

import (
	"maps"
	"slices"
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/model"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestCommitOutcomeMetrics counts returned observations rather than pointer writes. A wrong proposal has no
// outcome; a lost reply after installation is confirmed on resolution, but a dropped write stays indeterminate.
func TestCommitOutcomeMetrics(t *testing.T) {
	t.Parallel()
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	ctx, span := traces.Tracer("fixture").Start(ctx, "publication")
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	for _, test := range []struct {
		name    string
		applied bool
		want    model.TransactionResultType
		wantErr bool
	}{
		{"Success: applied write with lost reply", true, model.TransactionResultTypeCommitted, false},
		{"Error: write dropped with no proof of outcome", false, model.TransactionResultTypeIndeterminate, true},
	} {
		e := newRCEnv(t, rcOptions{})
		p, err := e.attachContext(ctx, uuid.New().String())
		if err != nil {
			t.Fatal(err)
		}
		x := pcAdmit(t, e, p)
		pp, err := p.s.Prepare(ctx, x.prepareArgs(pcResult(t, 3)))
		if err != nil {
			t.Fatal(err)
		}
		wrong := pp
		wrong.Proposal[0] ^= 1
		commit := func(proposal model.PreparedProposal) (model.TransactionResult, error) {
			return p.s.Commit(ctx, catalog.CommitArgs{Proposal: proposal, Command: x.cmd, Credential: e.access.credential(x.principal)})
		}
		if out, err := commit(wrong); err == nil || out.Type() != model.TransactionResultTypeNotSet {
			t.Fatal("wrong proposal produced an outcome", err)
		}
		fault := fakeFault{Match: e.fb.on(fakePut, "catalog/current.pb"), Reply: fakeDropped}
		if test.applied {
			fault.Reply = fakeLost
		}
		e.fb.arm(fault)
		for range 2 {
			out, err := commit(pp)
			if (err != nil) != test.wantErr || out.Type() != test.want {
				t.Fatalf("%s: got %v, %v", test.name, out.Type(), err)
			}
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "iceflow.catalog.commit.outcomes" {
				continue
			}
			for _, p := range m.Data.(metricdata.Sum[int64]).DataPoints {
				outcome, ok := p.Attributes.Value("outcome")
				if !ok || p.Attributes.Len() != 1 {
					t.Fatal("unexpected commit labels", p.Attributes)
				}
				got[outcome.AsString()] += p.Value
			}
		}
	}
	if !maps.Equal(got, map[string]int64{"committed": 2, "indeterminate": 2}) {
		t.Fatal("unexpected commit observations", got)
	}
	span.End()
	var outcomes []string
	for _, event := range recorder.Ended()[0].Events() {
		if event.Name != "iceflow.catalog.commit.outcome" {
			continue
		}
		if len(event.Attributes) != 1 || event.Attributes[0].Key != "outcome" {
			t.Fatal("unexpected commit event attributes", event.Attributes)
		}
		outcomes = append(outcomes, event.Attributes[0].Value.AsString())
	}
	if !slices.Equal(outcomes, []string{"committed", "committed", "indeterminate", "indeterminate"}) {
		t.Fatal("unexpected traced outcomes", outcomes)
	}
}
