//go:build iceflow_azure_probe

package catalog

import (
	"crypto/tls"
	"fmt"
	"maps"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/Azure/azure-sdk-for-go/sdk/azcore/policy"
	"github.com/Azure/azure-sdk-for-go/sdk/azidentity"
	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// poolProbeToken holds one operator token for the bounded probe; it is not a dispatcher credential.
type poolProbeToken struct{ token blob.Token }

// Token lends the operator token for the public Storage audience only.
func (s poolProbeToken) Token(ctx context.Context, scope string) (blob.Token, error) {
	if scope != "https://storage.azure.com/.default" {
		return blob.Token{}, fmt.Errorf("unexpected storage audience")
	}
	if err := ctx.Err(); err != nil {
		return blob.Token{}, err
	}
	return s.token, nil
}

// poolProbeWire permits a synchronous fixture to send only three specific conditional writes, exact-name reads,
// and the four fresh-prefix inventory listings. Every write permission is consumed before transport.
type poolProbeWire struct {
	scope      Scope
	root, cell string
	prior      blob.ETag
	writes     int
	refused    int
	next       http.RoundTripper
	acks       [3]blob.ETag
	withhold   int // One-based PUT ordinal; zero delivers every reply.
	withheld   bool
}

// poolProbeTransport confines the operator's requests to direct, uncompressed HTTP/1.1 over TLS.
func poolProbeTransport() *http.Transport {
	p := &http.Protocols{}
	p.SetHTTP1(true)
	return &http.Transport{Protocols: p, DisableCompression: true, TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS12}}
}

// permits checks one request against the probe's namespace and ordered writes without consuming a permission.
func (w *poolProbeWire) permits(r *http.Request) bool {
	u := r.URL
	if u.Scheme != "https" || u.Host != w.scope.Account+".blob.core.windows.net" || u.User != nil ||
		(r.Host != "" && r.Host != u.Host) || u.Opaque != "" || u.ForceQuery {
		return false
	}
	container := "/" + w.scope.Container + "/"
	if u.RawPath != "" && (!strings.HasPrefix(u.Path, container) || u.RawPath != container+url.PathEscape(strings.TrimPrefix(u.Path, container))) {
		return false
	}
	q, err := url.ParseQuery(u.RawQuery)
	if err != nil {
		return false
	}
	if r.Method == http.MethodGet && w.writes == 1 && u.Path == "/"+w.scope.Container {
		for _, p := range countedPrefixes() {
			want := url.Values{"restype": {"container"}, "comp": {"list"}, "prefix": {w.scope.Prefix + "/" + p}, "include": {"metadata"}}
			if q.Encode() == want.Encode() {
				return true
			}
		}
	}
	if u.RawQuery != "" || (u.Path != w.root && u.Path != w.cell) {
		return false
	}
	if r.Method == http.MethodGet && w.writes > 0 {
		return true
	}
	var kind, match, create string
	for name, values := range r.Header {
		var dst *string
		switch strings.ToLower(name) {
		case "x-ms-blob-type":
			dst = &kind
		case "if-match":
			dst = &match
		case "if-none-match":
			dst = &create
		default:
			key := strings.ToLower(name)
			if strings.HasPrefix(key, "if-") || strings.HasPrefix(key, "x-ms-if-") ||
				strings.HasPrefix(key, "x-ms-lease") || strings.HasPrefix(key, "x-ms-immutability") ||
				strings.HasPrefix(key, "x-ms-legal-hold") || strings.HasPrefix(key, "x-ms-copy") {
				return false
			}
			continue
		}
		if len(values) != 1 || values[0] == "" || *dst != "" {
			return false
		}
		*dst = values[0]
	}
	if r.Method != http.MethodPut || kind != "BlockBlob" || r.ContentLength <= 0 || r.ContentLength > 1024 {
		return false
	}
	return (w.writes == 0 && u.Path == w.root || w.writes == 2 && u.Path == w.cell) && match == "" && create == "*" ||
		w.writes == 1 && u.Path == w.root && w.prior.Valid() && match == string(w.prior) && create == ""
}

// RoundTrip consumes the permission before sending and captures each successful PUT's ETag. At a scheduled cut
// it closes an acknowledged response and returns only a local error to the SDK; it never resends.
func (w *poolProbeWire) RoundTrip(r *http.Request) (*http.Response, error) {
	if !w.permits(r) {
		w.refused++
		if r.Body != nil {
			_ = r.Body.Close()
		}
		return nil, fmt.Errorf("unapproved %s after %d writes (host matches %t, raw path %q, headers %v, query keys %v)",
			r.Method, w.writes, r.Host == r.URL.Host, r.URL.RawPath, slices.Sorted(maps.Keys(r.Header)), slices.Sorted(maps.Keys(r.URL.Query())))
	}
	if r.Method != http.MethodPut {
		return w.next.RoundTrip(r)
	}
	i := w.writes
	w.writes++
	resp, err := w.next.RoundTrip(r)
	if err == nil && resp.StatusCode == http.StatusCreated {
		w.acks[i] = blob.ETag(resp.Header.Get("ETag"))
		if w.withhold == i+1 {
			if err := resp.Body.Close(); err != nil {
				return nil, err
			}
			w.withheld = true
			return nil, fmt.Errorf("probe withheld PUT %d acknowledgment", i+1)
		}
	}
	return resp, err
}

// TestAzureDisposablePool reserves from a newly created v1 provider root, opens its empty identity cell, then
// reopens the same grant on a fresh client. It runs serially, never dispatches a catalog target write and does
// not establish scope exclusivity, process restart, authority, recovery from lost replies or a usable catalog.
func TestAzureDisposablePool(t *testing.T) {
	runDisposablePool(t, 0)
}

// TestAzureDisposablePoolReply independently withholds either the grant CAS or cell create acknowledgment.
// Each schedule gets its own fresh prefix. Neither simulates a service failure or changes credentials.
func TestAzureDisposablePoolReply(t *testing.T) {
	for _, ordinal := range []int{2, 3} {
		runDisposablePool(t, ordinal)
	}
}

// runDisposablePool checks the exact allocated state across fresh clients and optionally one injected reply loss.
func runDisposablePool(t *testing.T, ordinal int) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	scope := Scope{Account: os.Getenv("ICEFLOW_PROBE_ACCOUNT"), Container: os.Getenv("ICEFLOW_PROBE_CONTAINER"), Prefix: "pool-check/" + uuid.New().String()}
	if err := scope.Validate(); err != nil || !strings.HasPrefix(scope.Container, "iceflow-probe-") || os.Getenv("ICEFLOW_APPROVED_PROBE_SCOPE") != scope.Account+"/"+scope.Container {
		t.Fatal("explicitly approve a disposable ACCOUNT/iceflow-probe-* container")
	}
	const capacity, grant = 100, 80
	tx := model.TransactionID(strings.Repeat("a", 64))
	dir := "/" + scope.Container + "/" + scope.Prefix + "/"
	transport := poolProbeTransport()
	defer transport.CloseIdleConnections()
	wire := &poolProbeWire{scope: scope, root: dir + canonicalPoolRoot, cell: dir + canonicalPoolRoot + ".cells/" + string(tx) + ".pb", next: transport, withhold: ordinal}
	cli, err := azidentity.NewAzureCLICredential(nil)
	if err != nil {
		t.Fatal(err)
	}
	token, err := cli.GetToken(ctx, policy.TokenRequestOptions{Scopes: []string{"https://storage.azure.com/.default"}})
	if err != nil {
		t.Fatal(err)
	}
	deadline, _ := ctx.Deadline()
	if !token.ExpiresOn.After(deadline.Add(time.Minute)) {
		t.Fatal("operator token does not cover the probe deadline with one minute of margin")
	}
	source := poolProbeToken{blob.Token{Value: token.Token, ExpiresAt: token.ExpiresOn}}
	t.Logf("operator-only v1 pool: https://%s.blob.core.windows.net%s", scope.Account, wire.root)
	fresh := func() scopeCells {
		t.Helper()
		p, err := canonicalPool(ctx, func() blob.Store {
			s, err := blob.New(ctx, blob.NewArgs{AccountURL: "https://" + scope.Account + ".blob.core.windows.net", Container: scope.Container, Prefix: scope.Prefix,
				CredentialMode: blob.CredentialDefaultChain, UploadTimeout: time.Minute, LeaseAcquisitions: 1}, blob.WithCredentials(source), blob.WithTransport(wire))
			if err != nil {
				t.Fatal(err)
			}
			return s
		}, scope, capacity)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	p := fresh()
	empty := &dispatch.ScopeCells{FormatVersion: 1, Account: scope.Account, Container: scope.Container, Prefix: scope.Prefix, Capacity: capacity}
	if err := writeProviderRecord(ctx, p.cells, p.root, "", empty); err != nil {
		t.Fatalf("root create not confirmed; stop without replay: %v", err)
	}
	initial, tag, room, err := p.load(ctx)
	if err != nil || !tag.Valid() || tag != wire.acks[0] || room != capacity || !proto.Equal(initial, empty) {
		t.Fatalf("unexpected initial funding: free %d tag %s: %v", room, tag, err)
	}
	wire.prior = tag
	wantRoot := proto.Clone(empty).(*dispatch.ScopeCells)
	wantRoot.Allocations = []*dispatch.CellAllocation{{Transaction: string(tx), Capacity: grant}}
	wantCell := &dispatch.IdentitySlot{FormatVersion: 1, Account: scope.Account, Destination: newLayout(scope).location(identityName(tx)), Capacity: grant}
	slot, err := p.open(ctx, tx, grant)
	if ordinal != 0 {
		if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INDETERMINATE_COMMIT ||
			slot.cell != "" || !wire.withheld || wire.writes != ordinal || wire.refused != 0 {
			t.Fatalf("PUT %d: unexpected issuer result: writes %d, refusals %d, withheld %t: %v", ordinal, wire.writes, wire.refused, wire.withheld, err)
		}
		p = fresh()
		root, version, remaining, loadErr := p.load(ctx)
		if loadErr != nil || !version.Valid() || version == tag || version != wire.acks[1] || !proto.Equal(root, wantRoot) || remaining != capacity-grant {
			t.Fatalf("PUT %d: grant not visible before reopen: %s %d: %v", ordinal, version, remaining, loadErr)
		}
		before, cellVersion, readErr := p.slot(tx).load(ctx)
		if ordinal == 2 && !blob.MissingObject(readErr) ||
			ordinal == 3 && (readErr != nil || !cellVersion.Valid() || cellVersion != wire.acks[2] || !proto.Equal(before, wantCell)) {
			t.Fatalf("PUT %d: unexpected cell before reopen: %s: %v", ordinal, cellVersion, readErr)
		}
		slot, err = p.open(ctx, tx, grant)
		if err != nil {
			t.Fatalf("PUT %d: fresh open: %v", ordinal, err)
		}
		t.Logf("PUT %d acknowledgment withheld: issuer returned indeterminate; fresh client observed funded root %s", ordinal, version)
	} else if err != nil {
		t.Fatal(err)
	}
	cell, cellTag, err := slot.load(ctx)
	if err != nil || !cellTag.Valid() || cellTag != wire.acks[2] || !proto.Equal(cell, wantCell) {
		t.Fatalf("unconfirmed empty cell at %s: %v", cellTag, err)
	}
	record, allocated, free, err := p.load(ctx)
	if err != nil || !allocated.Valid() || allocated != wire.acks[1] || allocated == tag || free != capacity-grant || !proto.Equal(record, wantRoot) {
		t.Fatalf("unexpected allocated root: free %d, tag %s: %v", free, allocated, err)
	}
	cold := fresh()
	opened, err := cold.open(ctx, tx, grant)
	if err != nil {
		t.Fatal(err)
	}
	check, version, err := opened.load(ctx)
	if err != nil || version != cellTag || !proto.Equal(check, cell) {
		t.Fatalf("fresh cell changed %s -> %s: %v", cellTag, version, err)
	}
	_, err = cold.open(ctx, tx, grant-1)
	if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_PRECONDITION_FAILED {
		t.Fatalf("expected resize refusal: %v", err)
	}
	final, last, balance, err := cold.load(ctx)
	if err != nil || last != allocated || balance != free || !proto.Equal(final, record) || wire.writes != 3 || wire.refused != 0 {
		t.Fatalf("fresh root changed or grant replayed: %s %d writes %d: %v", last, balance, wire.writes, err)
	}
	t.Logf("root %s -> %s; cell %s; %d of %d logical bytes remain", tag, allocated, cellTag, free, capacity)
}
