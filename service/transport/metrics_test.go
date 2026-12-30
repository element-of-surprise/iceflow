package transport

import (
	"maps"
	"testing"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/context"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// TestRPCMetrics checks both endpoints' completed-call histograms on a private provider. An authentication refusal
// and a later closed-gate refusal have distinct transport outcomes without labeling any request data. An unknown
// route counts as a start under "other" but does not reach the handler that reports completion.
func TestRPCMetrics(t *testing.T) {
	t.Parallel()
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx := context.SetMeterProvider(t.Context(), provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	p, _ := providers()
	e := newEnvContext(ctx, t, p)
	if err := e.public.Invoke(ctx, "/unregistered.Service/UniqueName", &pb.ListTablesRequest{}, &pb.ListTablesResponse{}); status.Code(err) != codes.Unimplemented {
		t.Fatal("expected unknown service refusal", err)
	}
	if _, err := pb.NewCatalogServiceClient(e.public).ListTables(ctx, &pb.ListTablesRequest{}); status.Code(err) != codes.Unauthenticated {
		t.Fatal("expected missing credential refusal", err)
	}
	if err := e.server.StopAdmission(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := admin.NewClusterServiceClient(e.admin).ListMembers(ctx, &admin.ListMembersRequest{}); status.Code(err) != codes.Unavailable {
		t.Fatal("expected closed gate refusal", err)
	}
	e.server.public.GracefulStop()
	e.server.admin.GracefulStop()
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	got := map[[2]string]uint64{}
	started := map[string]int64{}
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name == "grpc.server.call.started" {
				for _, point := range m.Data.(metricdata.Sum[int64]).DataPoints {
					method, _ := point.Attributes.Value("grpc.method")
					if point.Attributes.Len() != 1 {
						t.Fatal("unexpected call start labels", point.Attributes)
					}
					started[method.AsString()] += point.Value
				}
			}
			if m.Name != "grpc.server.call.duration" {
				continue
			}
			for _, point := range m.Data.(metricdata.Histogram[float64]).DataPoints {
				method, _ := point.Attributes.Value("grpc.method")
				code, _ := point.Attributes.Value("grpc.status")
				if point.Attributes.Len() != 2 {
					t.Fatal("unexpected transport labels", point.Attributes)
				}
				got[[2]string{method.AsString(), code.AsString()}] += point.Count
			}
		}
	}
	want := map[[2]string]uint64{
		{"iceflow.CatalogService/ListTables", "UNAUTHENTICATED"}:    1,
		{"iceflow.admin.ClusterService/ListMembers", "UNAVAILABLE"}: 1,
	}
	if !maps.Equal(got, want) {
		t.Fatalf("completed calls: got %v, want %v", got, want)
	}
	if !maps.Equal(started, map[string]int64{"other": 1, "iceflow.CatalogService/ListTables": 1, "iceflow.admin.ClusterService/ListMembers": 1}) {
		t.Fatalf("unexpected started calls: %v", started)
	}
}
