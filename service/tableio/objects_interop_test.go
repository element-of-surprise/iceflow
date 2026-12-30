//go:build iceflow_iceberg_interop

package tableio

import (
	"bytes"
	"crypto/sha256"
	"fmt"
	"io"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// fixtureHTTP answers only the Blob GET requests expected by a single test row.
type fixtureHTTP func(*http.Request) (*http.Response, error)

// RoundTrip supplies the row's local response without network access.
func (f fixtureHTTP) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

// fixtureToken supplies a token only to the fixture's isolated HTTP transport.
type fixtureToken struct{}

// Token returns a nonsecret fixture value.
func (fixtureToken) Token(context.Context, string) (blob.Token, error) {
	return blob.Token{Value: "fixture", ExpiresAt: time.Now().Add(time.Hour)}, nil
}

// TestTableObjects verifies both metadata roots through the actual Azure adapter over a fixture HTTP transport.
// The newer root retains both listed snapshots, including the Parquet file deleted from the current snapshot.
// A manifest whose Blob length contradicts the list is refused without reading its body. A bounded walk charges
// repeated manifests but not already verified data, and refuses an unaffordable live file set before its first GET.
func TestTableObjects(t *testing.T) {
	t.Parallel()
	oracle, load := manifestFixture(t, "azure")
	id, err := model.ParseTableID(t.Context(), oracle.UUID)
	if err != nil {
		t.Fatal(err)
	}
	tests := []struct {
		name    string
		count   int
		fault   string
		wantErr bool
	}{
		{"Success: earlier exact root", 1, "", false},
		{"Error: live leaves exceed remaining bytes by one", 1, "leaf-bytes", true},
		{"Error: live leaves need one more GET than available", 1, "leaf-gets", true},
		{"Success: exact budget for two snapshots sharing verified data", 2, "exact-budget", false},
		{"Error: live file inventory exceeds capacity before any manifest opens", 1, "capacity", true},
		{"Success: later root retains historical data but not previous metadata", 2, "", false},
		{"Error: incomplete index descriptor refused before I/O", 2, "index", true},
		{"Error: root digest differs from catalog", 2, "root", true},
		{"Error: root belongs to another table", 2, "table", true},
		{"Error: manifest list used as metadata", 2, "role", true},
		{"Error: scope prefix only matches lexically", 2, "prefix", true},
		{"Error: late manifest is missing", 2, "missing", true},
		{"Error: manifest Blob length differs from list before body read", 2, "manifest-size", true},
		{"Error: late manifest body differs from its stored digest", 2, "digest", true},
		{"Error: same-length corrupt Parquet bytes", 2, "data-digest", true},
		{"Error: Parquet size differs from manifest despite matching Blob digest", 2, "size", true},
	}
	for _, test := range tests {
		metadata := oracle.Metadata
		if test.count == 1 {
			metadata = oracle.OldMetadata
		}
		want := map[string]catalog.ClosureObject{}
		add := func(loc string, role catalog.ObjectRole) {
			b := load(loc)
			want[loc] = catalog.ClosureObject{Ref: model.ObjectRef{Location: loc, Digest: sha256.Sum256(b), Size: int64(len(b))}, Role: role}
		}
		add(metadata, catalog.RoleIcebergMetadata)
		for _, snap := range oracle.Snapshots[:test.count] {
			add(snap.List, catalog.RoleIcebergManifestList)
			for _, m := range snap.Manifests {
				add(m, catalog.RoleIcebergManifest)
			}
			for _, path := range snap.Data {
				add(path, catalog.RoleData)
			}
		}
		head := oracle.Snapshots[1]
		late := head.Manifests[len(head.Manifests)-1]
		calls := []string{}
		var mismatched *bytes.Reader
		store, err := blob.New(t.Context(), blob.NewArgs{AccountURL: "https://fixture.blob.core.windows.net", Container: "warehouse",
			Prefix: "iceflow", CredentialMode: blob.CredentialManagedIdentity, UploadTimeout: time.Minute, LeaseAcquisitions: 1},
			blob.WithCredentials(fixtureToken{}), blob.WithTransport(fixtureHTTP(func(r *http.Request) (*http.Response, error) {
				loc := "az:/" + r.URL.Path
				calls = append(calls, loc)
				if _, ok := want[loc]; !ok || r.Method != http.MethodGet {
					t.Fatalf("%s: unexpected %s %s", test.name, r.Method, loc)
				}
				b := load(loc)
				h := http.Header{}
				h.Set("Date", time.Now().UTC().Format(http.TimeFormat))
				h.Set("ETag", `"fixture"`)
				status := http.StatusOK
				if loc == head.Data[0] && test.fault == "size" || loc == late && test.fault == "manifest-size" {
					b = append(b, 0)
				}
				h.Set("x-ms-meta-iceflow_sha256", fmt.Sprintf("%x", sha256.Sum256(b)))
				if loc == late && test.fault == "digest" || loc == head.Data[0] && test.fault == "data-digest" {
					b[len(b)-1] ^= 1
				}
				if loc == late && test.fault == "missing" {
					status, b = http.StatusNotFound, nil
					h.Set("x-ms-error-code", "BlobNotFound")
				}
				h.Set("Content-Length", strconv.Itoa(len(b)))
				body := bytes.NewReader(b)
				if loc == late && test.fault == "manifest-size" {
					mismatched = body
				}
				return &http.Response{StatusCode: status, Header: h, Body: io.NopCloser(body), ContentLength: int64(len(b)), Request: r}, nil
			})))
		if err != nil {
			t.Fatal(err)
		}
		ref := want[metadata].Ref
		ref.Size = 0 // Persisted catalog references do not carry the size.
		scope := catalog.Scope{Account: "fixture", Container: "warehouse", Prefix: "iceflow"}
		tbl := model.Table{Name: model.NewTableName("test", "items"), ID: id, Metadata: ref}
		switch test.fault {
		case "table":
			tbl.Name = model.NewTableName("test", "item")
		case "role":
			tbl.Metadata = want[head.List].Ref
		case "prefix":
			scope.Prefix = "ice"
		}
		if test.fault == "root" {
			tbl.Metadata.Digest[0] ^= 1
		}
		if test.fault == "index" {
			tbl.Indexes = []model.IndexRef{{ConstraintID: "advertised"}}
		}
		limit := len(want)
		if test.fault == "capacity" {
			limit--
		}
		reader := closureReader{get: store.Get}
		switch test.fault {
		case "leaf-bytes", "leaf-gets", "exact-budget":
			budget := closureOptions{reads: 1, bytes: want[metadata].Ref.Size}
			for _, snap := range oracle.Snapshots[:test.count] {
				budget.reads += 1 + len(snap.Manifests)
				budget.bytes += want[snap.List].Ref.Size
				for _, path := range snap.Manifests {
					budget.bytes += want[path].Ref.Size
				}
			}
			for _, obj := range want {
				if obj.Role == catalog.RoleData {
					budget.reads++
					budget.bytes += obj.Ref.Size
				}
			}
			if test.fault == "leaf-bytes" {
				budget.bytes--
			}
			if test.fault == "leaf-gets" {
				budget.reads--
			}
			reader.left = &budget
		}
		got, err := tableObjects(t.Context(), &reader, scope, tbl.Immutable(), limit)
		if test.wantErr {
			if err == nil || got != nil {
				t.Fatalf("%s: got %v, %v", test.name, got, err)
			}
			switch test.fault {
			case "leaf-bytes", "leaf-gets":
				snap := oracle.Snapshots[0]
				if len(snap.Data) < 2 || !slices.Equal(calls, append([]string{metadata, snap.List}, snap.Manifests...)) ||
					errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED {
					t.Fatalf("%s: unexpected reads %v or refusal %v", test.name, calls, err)
				}
			case "capacity":
				if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED ||
					!slices.Equal(calls, []string{metadata, oracle.Snapshots[0].List}) {
					t.Fatalf("%s: unexpected reads %v or refusal %v", test.name, calls, err)
				}
			case "index", "table", "role", "prefix":
				if len(calls) != 0 {
					t.Fatalf("%s: unexpected reads %v", test.name, calls)
				}
			case "root":
				if !slices.Equal(calls, []string{metadata}) {
					t.Fatalf("%s: unexpected reads %v", test.name, calls)
				}
			case "missing", "digest":
				if len(calls) < 3 || calls[len(calls)-1] != late {
					t.Fatalf("%s: unexpected reads %v", test.name, calls)
				}
			case "manifest-size":
				if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_CORRUPT_METADATA || mismatched == nil ||
					int64(mismatched.Len()) != mismatched.Size() {
					t.Fatalf("%s: wrong refusal or read mismatched body: %v", test.name, err)
				}
			case "size", "data-digest":
				if len(calls) < 3 || calls[len(calls)-1] != head.Data[0] {
					t.Fatalf("%s: unexpected reads %v", test.name, calls)
				}
			}
			continue
		}
		if err != nil || len(got) != len(want) {
			t.Fatalf("%s: got %v, %v; want %v", test.name, got, err, want)
		}
		for i, loc := range slices.Sorted(maps.Keys(want)) {
			if got[i] != want[loc] {
				t.Fatalf("%s: got %+v, want %+v", test.name, got[i], want[loc])
			}
		}
	}
}
