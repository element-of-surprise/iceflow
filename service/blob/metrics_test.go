package blob_test

import (
	"net/http"
	"slices"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"go.opentelemetry.io/otel/attribute"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	sdktrace "go.opentelemetry.io/otel/sdk/trace"
	"go.opentelemetry.io/otel/sdk/trace/tracetest"
)

// TestHTTPDuration distinguishes a returned HTTP rejection from a lost reply. A local validation refusal does
// not add an observation, and neither the requested name nor an error message becomes a dimension.
func TestHTTPDuration(t *testing.T) {
	t.Parallel()
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	recorder := tracetest.NewSpanRecorder()
	traces := sdktrace.NewTracerProvider(sdktrace.WithSpanProcessor(recorder))
	ctx, span := traces.Tracer("fixture").Start(ctx, "read")
	defer func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	}()
	sends := 0
	rt := roundTripper(func(req *http.Request) (*http.Response, error) {
		sends++
		if sends == 1 {
			return reply(req, http.StatusNotFound, "BlobNotFound"), nil
		}
		return nil, errors.New("no reply")
	})
	store, err := blob.New(ctx, blob.NewArgs{AccountURL: account, Container: container, Prefix: prefix,
		CredentialMode: blob.CredentialManagedIdentity, UploadTimeout: time.Minute, LeaseAcquisitions: 1},
		blob.WithTransport(rt), blob.WithCredentials(credentials{}))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"", "missing", "unknown"} {
		if _, err := store.Get(ctx, name); err == nil {
			t.Fatal("expected refused read", name)
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	got := map[string]uint64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "iceflow.blob.http.duration" {
				continue
			}
			for _, p := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				method, _ := p.Attributes.Value("method")
				class, _ := p.Attributes.Value("response")
				if p.Attributes.Len() != 2 || method.AsString() != http.MethodGet {
					t.Fatal("unexpected dimensions", p.Attributes)
				}
				got[class.AsString()] += p.Count
			}
		}
	}
	if sends != 2 || len(got) != 2 || got["4xx"] != 1 || got["error"] != 1 {
		t.Fatalf("transport called %d times, histogram %v", sends, got)
	}
	span.End()
	var classes []string
	for _, event := range recorder.Ended()[0].Events() {
		if event.Name != "iceflow.blob.http.returned" {
			continue
		}
		attrs := attribute.NewSet(event.Attributes...)
		m, _ := attrs.Value("method")
		r, _ := attrs.Value("response")
		if attrs.Len() != 2 || m.AsString() != http.MethodGet {
			t.Fatal("unexpected exchange attributes", attrs)
		}
		classes = append(classes, r.AsString())
	}
	if !slices.Equal(classes, []string{"4xx", "error"}) {
		t.Fatal("exchange events differ from sends", classes)
	}
}
