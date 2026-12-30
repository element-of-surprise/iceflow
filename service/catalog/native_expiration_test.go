//go:build iceflow_iceberg_interop

package catalog_test

import (
	"bytes"
	"encoding/json"
	"maps"
	"os"
	"os/exec"
	"slices"
	"strconv"
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/gostdlib/base/values/immutable"
	sdk "go.opentelemetry.io/otel/sdk/metric"
	"go.opentelemetry.io/otel/sdk/metric/metricdata"
)

// fixtureExpirationPolicy places the oldest fixture snapshot one millisecond beyond the age floor at a time
// later than the parent update. Increasing MaxAgeMS by one then puts that snapshot exactly on the retained boundary.
func fixtureExpirationPolicy(t *testing.T, raw []byte, oldest int64) tableio.ExpirationPolicy {
	t.Helper()
	var parent struct {
		Updated   int64 `json:"last-updated-ms"`
		Snapshots []struct {
			ID   int64 `json:"snapshot-id"`
			Time int64 `json:"timestamp-ms"`
		} `json:"snapshots"`
	}
	if err := json.Unmarshal(raw, &parent); err != nil {
		t.Fatal(err)
	}
	for _, snap := range parent.Snapshots {
		if snap.ID == oldest && snap.Time > 0 && snap.Time <= parent.Updated {
			asOf := parent.Updated + 2
			return tableio.ExpirationPolicy{AsOfMS: asOf, MaxAgeMS: asOf - snap.Time - 1, KeepLast: 1, Inventory: 4}
		}
	}
	t.Fatal("missing historical timestamp in fixture metadata")
	return tableio.ExpirationPolicy{}
}

// TestProtectedExpiration checks the inclusive age floor and independently scans a metadata-only child and both
// parent versions. A substituted record, mismatched head, insufficient inventory or revoked access yields no child.
// A repeated retention ID invalidates even an otherwise exact candidate before any storage request.
// Advancing the preview time without moving the age cutoff preserves selection but invalidates the old child bytes.
func TestProtectedExpiration(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	dir := t.TempDir()
	old, current := writeNamedFlatRoots(t, e, flatWriter{binding: e.tables.Items, dir: dir, profile: "gc-enabled"})
	var ids []int64
	var parent []byte
	for _, b := range []testBinding{old, current} {
		rel, err := genesisRel(e.genesis.Scope, b.Metadata.Location)
		if err != nil {
			t.Fatal(err)
		}
		obj, ok := e.fb.object(rel)
		var metadata struct {
			Current int64 `json:"current-snapshot-id"`
		}
		if !ok || json.Unmarshal(obj.Data, &metadata) != nil || metadata.Current <= 0 {
			t.Fatal("missing fixture snapshot identity")
		}
		ids = append(ids, metadata.Current)
		parent = obj.Data
		ptr := e.publish(e.fb.clock.Now(), ggTable(e, b))
		e.fb.seed(ptr.Rel, ptr.Raw)
	}
	if ids[0] == ids[1] {
		t.Fatal("expected distinct fixture snapshots")
	}
	p := attachTableResolver(t, e)
	store := e.fb.client(crClient, 1)
	m, err := tableio.New(t.Context(), tableio.NewArgs{Store: store, Cache: crCache(t, store, crDir(t), 4), UploadLimit: 1})
	if err != nil {
		t.Fatal(err)
	}
	pin := e.cursor(4, current.TableID)
	ctx := auth.WithPrincipal(t.Context(), pin.Principal)
	reader := sdk.NewManualReader()
	provider := sdk.NewMeterProvider(sdk.WithReader(reader))
	ctx = context.SetMeterProvider(ctx, provider)
	t.Cleanup(func() {
		if err := provider.Shutdown(context.WithoutCancel(ctx)); err != nil {
			t.Error(err)
		}
	})
	policy := fixtureExpirationPolicy(t, parent, ids[0])
	tests := []struct {
		name                                           string
		version                                        int
		wrongRecord, wrongHead, small, revoke, wantErr bool
		want                                           []int64
	}{
		{"Success: current returns precisely the historical head", 4, false, false, false, false, false, ids[:1]},
		{"Success: historical record has no old ancestor", 3, false, false, false, false, false, nil},
		{"Error: substituted record", 3, true, false, false, false, true, nil},
		{"Error: current table head on historical record", 3, false, true, false, false, true, nil},
		{"Error: inventory too small", 4, false, false, true, false, true, nil},
		{"Error: revoked reader gets no warmed candidates", 4, false, false, false, true, true, nil},
	}
	var built []byte
	for _, test := range tests {
		sid := modelID(t, model.ParseSnapshotID, e.ids[test.version])
		view, key, err := p.s.AtRecord(ctx, sid)
		if err != nil {
			t.Fatal(err)
		}
		tab, ok := view.GetTables().Get(model.NewTableName(current.Namespace, current.Table))
		if !ok {
			t.Fatal("missing fixture table")
		}
		if test.wrongRecord {
			key = model.NewObjectKey(key.Location(), model.Digest{})
		}
		if test.wrongHead {
			tab = tab.SetMetadata(current.Metadata)
		}
		if test.revoke {
			e.access.policy.revoke(pin.Principal)
		}
		pol := policy
		if test.small {
			pol.Inventory = 1
		}
		r := tableio.MetadataRead{Table: tab, Snapshot: sid, Record: key, Credential: pin.Credential, Deadline: pin.Deadline, CloseTimeout: time.Second}
		if len(test.want) > 0 {
			if ids := canceledReadRelease(t, ctx, e, func(call context.Context) ([]int64, error) {
				return m.ReadExpirationCandidates(call, p.s, r, pol)
			}); ids != nil {
				t.Fatal("canceled release returned expiration candidates")
			}
			exact := pol
			exact.MaxAgeMS++
			if ids, err := m.ReadExpirationCandidates(ctx, p.s, r, exact); err != nil || len(ids) != 0 {
				t.Fatalf("snapshot exactly at retention age was nominated: %v, %v", ids, err)
			}
			if child, err := m.PreviewExpiration(ctx, p.s, r, exact); err != nil || child != nil {
				t.Fatalf("snapshot exactly at retention age changed metadata: %v", err)
			}
			pinned := pol
			pinned.Retain = immutable.NewSlice(slices.Clone(test.want))
			if ids, err := m.ReadExpirationCandidates(ctx, p.s, r, pinned); err != nil || len(ids) != 0 {
				t.Fatalf("explicitly retained historical ID nominated for expiration: %v, %v", ids, err)
			}
			if child, err := m.PreviewExpiration(ctx, p.s, r, pinned); err != nil || child != nil {
				t.Fatalf("expiration preview changed metadata despite explicit retention: %v", err)
			}
			pinned.Retain = immutable.NewSlice([]int64{0})
			mark := len(e.fb.events())
			if child, err := m.PreviewExpiration(ctx, p.s, r, pinned); err == nil || child != nil || len(e.fb.events()) != mark {
				t.Fatalf("invalid explicit retain set reached storage: %v", err)
			}
		}
		got, err := m.ReadExpirationCandidates(ctx, p.s, r, pol)
		if (err != nil) != test.wantErr || !slices.Equal(got, test.want) || err != nil && got != nil {
			t.Fatalf("%s: got %v, %v", test.name, got, err)
		}
		child, err := m.PreviewExpiration(ctx, p.s, r, pol)
		if (err != nil) != test.wantErr || (child != nil) != (len(test.want) > 0) {
			t.Fatalf("%s: child present %v, error %v", test.name, child != nil, err)
		}
		if child != nil {
			built = bytes.Clone(child)
			if err := m.RecheckExpiration(ctx, p.s, r, pol, child); err != nil {
				t.Fatalf("cannot replay exact candidate: %v", err)
			}
			repeated := pol
			repeated.Retain = immutable.NewSlice([]int64{ids[0], ids[1], ids[0]})
			mark := len(e.fb.events())
			selected, selectErr := m.ReadExpirationCandidates(ctx, p.s, r, repeated)
			preview, previewErr := m.PreviewExpiration(ctx, p.s, r, repeated)
			replayErr := m.RecheckExpiration(ctx, p.s, r, repeated, child)
			if selected != nil || preview != nil || fakeTypeOf(selectErr) != errors.TypeInvalidArgument ||
				fakeTypeOf(previewErr) != errors.TypeInvalidArgument || fakeTypeOf(replayErr) != errors.TypeInvalidArgument || len(e.fb.events()) != mark {
				t.Fatalf("duplicate retain set produced evidence or reached storage: select %v, preview %v, replay %v", selectErr, previewErr, replayErr)
			}
			if err := m.RecheckExpiration(ctx, p.s, r, pol, append(bytes.Clone(child), ' ')); fakeTypeOf(err) != errors.TypeInvalidArgument {
				t.Fatalf("replay accepted different stored bytes: %v", err)
			}
			protected := pol
			protected.Retain = immutable.NewSlice(slices.Clone(test.want))
			if err := m.RecheckExpiration(ctx, p.s, r, protected, child); fakeTypeOf(err) != errors.TypeInvalidArgument {
				t.Fatalf("candidate survived a new explicit retain obligation: %v", err)
			}
			python := os.Getenv("ICEFLOW_ICEBERG_PYTHON")
			if python == "" {
				python = "python3"
			}
			cmd := exec.CommandContext(ctx, python, "-B", "../testing/iceberg/protected_expiration_readback.py",
				dir, old.Metadata.Location, current.Metadata.Location, strconv.FormatInt(policy.AsOfMS, 10))
			cmd.Stdin = bytes.NewReader(child)
			if out, err := cmd.CombinedOutput(); err != nil {
				t.Fatalf("%s: independent readback: %v: %s", test.name, err, out)
			}
			var before, after map[string]json.RawMessage
			if err := json.Unmarshal(parent, &before); err != nil {
				t.Fatal(err)
			}
			if err := json.Unmarshal(child, &after); err != nil {
				t.Fatal(err)
			}
			later := pol
			later.AsOfMS++
			later.MaxAgeMS++ // Keep the selection cutoff identical.
			fresh, err := m.PreviewExpiration(ctx, p.s, r, later)
			if err != nil {
				t.Fatal("later expiration preview:", err)
			}
			var shifted map[string]json.RawMessage
			if err := json.Unmarshal(fresh, &shifted); err != nil || string(shifted["last-updated-ms"]) != strconv.FormatInt(later.AsOfMS, 10) {
				t.Fatal("later preview did not record its own time", err)
			}
			shifted["last-updated-ms"] = after["last-updated-ms"]
			if !maps.EqualFunc(shifted, after, slices.Equal[json.RawMessage, byte]) {
				t.Fatal("later preview changed more than the timestamp at the same cutoff")
			}
			if err := m.RecheckExpiration(ctx, p.s, r, later, child); fakeTypeOf(err) != errors.TypeInvalidArgument {
				t.Fatal("later preview accepted stale bytes for the same selected snapshots", err)
			}
			if err := m.RecheckExpiration(ctx, p.s, r, later, fresh); err != nil {
				t.Fatal("later preview refused its own exact bytes", err)
			}
			for key, v := range before {
				switch key {
				case "snapshots", "metadata-log", "snapshot-log", "last-updated-ms":
					continue
				}
				var compact bytes.Buffer
				if err := json.Compact(&compact, v); err != nil || !bytes.Equal(compact.Bytes(), after[key]) {
					t.Fatalf("unrelated field %q changed", key)
				}
			}
			var history struct {
				Snapshots []struct {
					ID int64 `json:"snapshot-id"`
				} `json:"snapshots"`
				Log []struct {
					ID int64 `json:"snapshot-id"`
				} `json:"snapshot-log"`
				Previous []struct {
					File string `json:"metadata-file"`
				} `json:"metadata-log"`
				Time int64 `json:"last-updated-ms"`
			}
			if err := json.Unmarshal(child, &history); err != nil || len(history.Snapshots) != 1 || history.Snapshots[0].ID != ids[1] ||
				len(history.Log) != 1 || history.Log[0].ID != ids[1] || len(history.Previous) == 0 ||
				history.Previous[len(history.Previous)-1].File != current.Metadata.Location || history.Time != pol.AsOfMS {
				t.Fatalf("%s: wrong child snapshot, log, timestamp or parent: %v", test.name, err)
			}
			ptr := e.publish(e.fb.clock.Now(), ggTable(e, current))
			e.fb.seed(ptr.Rel, ptr.Raw)
			if err := m.RecheckExpiration(ctx, p.s, r, pol, child); fakeTypeOf(err) != errors.TypePreconditionFailed {
				t.Fatalf("replay did not refuse a new catalog base with the same table head: %v", err)
			}
		}
		if test.revoke {
			if err := m.RecheckExpiration(ctx, p.s, r, pol, built); fakeTypeOf(err) != errors.TypeUnauthorized {
				t.Fatalf("revoked replay was not refused at read admission: %v", err)
			}
		}
		if _, live := ptRegistrations(t, e); live != 0 {
			t.Fatalf("%s: leaked %d registrations", test.name, live)
		}
	}
	var data metricdata.ResourceMetrics
	if err := reader.Collect(ctx, &data); err != nil {
		t.Fatal(err)
	}
	var samples uint64
	var candidates int64
	for _, scope := range data.ScopeMetrics {
		for _, m := range scope.Metrics {
			if m.Name != "iceflow.expiration.candidates" {
				continue
			}
			for _, p := range m.Data.(metricdata.Histogram[int64]).DataPoints {
				if p.Attributes.Len() != 0 {
					t.Fatal("candidate observations must not identify the caller or table", p.Attributes)
				}
				samples += p.Count
				candidates += p.Sum
			}
		}
	}
	if samples != 4 || candidates != 1 {
		t.Fatalf("got %d observations totaling %d candidates; want three empty and one single-candidate observation", samples, candidates)
	}
}
