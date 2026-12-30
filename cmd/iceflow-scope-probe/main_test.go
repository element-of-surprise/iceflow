package main

import (
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// probeToken is a synthetic credential for a transport that never opens a connection.
type probeToken struct{ err error }

// Token returns fixture data without consulting any identity service.
func (p probeToken) Token(context.Context, string) (blob.Token, error) {
	if p.err != nil {
		return blob.Token{}, p.err
	}
	return blob.Token{Value: "fixture", ExpiresAt: time.Now().Add(time.Hour)}, nil
}

// TestCheckLines checks unordered probe and storage evidence and the expected workload identities without opening a client.
func TestCheckLines(t *testing.T) {
	t.Parallel()
	runID := uuid.New().String()
	target := " target=https://fixture.blob.core.windows.net/iceflow-probe-test/scope-check/" + runID + "/"
	clients := map[string]string{"previous": uuid.New().String(), "rollback": uuid.New().String(), "dispatcher": uuid.New().String()}
	line := func(role, marker, request, outcome string) string {
		s := "role=" + role + target + marker + " requested-client-id=" + clients[role] + " " + outcome +
			" request-id=" + request + " server-date=2026-12-09T12:34:56Z"
		if role != "dispatcher" {
			s += " status=403 code=AuthorizationPermissionMismatch"
		}
		return s + "\n"
	}
	a, b := uuid.New().String(), uuid.New().String()
	x, y := uuid.New().String(), uuid.New().String()
	dispatcher := line("dispatcher", a, x, `created etag="1"`)
	previous := line("previous", b, y, "denied")
	rollback := line("rollback", uuid.New().String(), uuid.New().String(), "denied")
	valid := rollback + dispatcher + previous
	base := []string{"check-lines", "fixture", "iceflow-probe-test", runID}
	for _, test := range []struct {
		name    string
		ids     []string
		wantErr bool
	}{
		{"Success: expected clients match roles independently of line order", []string{clients["previous"], clients["rollback"], clients["dispatcher"]}, false},
		{"Error: previous and rollback client IDs exchanged", []string{clients["rollback"], clients["previous"], clients["dispatcher"]}, true},
		{"Error: omitted expected dispatcher", []string{clients["previous"], clients["rollback"]}, true},
		{"Error: malformed expected client", []string{clients["previous"], clients["rollback"], "invalid"}, true},
	} {
		err := run(t.Context(), append(base, test.ids...), strings.NewReader(valid), io.Discard, nil)
		if (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	tests := []struct {
		name, input string
		wantErr     bool
	}{
		{"Success: three roles out of order", valid, false},
		{"Success: previous and rollback request the same excluded identity", strings.Replace(valid, clients["previous"], clients["rollback"], 1), false},
		{"Error: previous requested the dispatcher's identity", strings.Replace(valid, clients["previous"], clients["dispatcher"], 1), true},
		{"Error: rollback requested the dispatcher's identity", strings.Replace(valid, clients["rollback"], clients["dispatcher"], 1), true},
		{"Error: previous workload missing", rollback + dispatcher, true},
		{"Error: extra evidence", valid + previous, true},
		{"Error: incomplete final line", strings.TrimSuffix(valid, "\n"), true},
		{"Error: marker from another run", strings.Replace(valid, runID, uuid.New().String(), 1), true},
		{"Error: repeated role", strings.Replace(valid, "role=previous", "role=rollback", 1), true},
		{"Error: repeated marker", strings.Replace(valid, a, b, 1), true},
		{"Error: repeated request ID", strings.Replace(valid, x, y, 1), true},
		{"Error: denial without exact code", strings.Replace(valid, "AuthorizationPermissionMismatch", "AuthorizationFailure", 1), true},
		{"Error: undated create", strings.Replace(valid, dispatcher, strings.Replace(dispatcher, "12:34:56Z", "12:34:66Z", 1), 1), true},
		{"Error: weak marker version", strings.Replace(valid, `etag="1"`, `etag=W/"1"`, 1), true},
		{"Error: unbounded input", strings.Repeat("x", 65537), true},
	}
	for _, test := range tests {
		var out strings.Builder
		err := run(t.Context(), []string{"check-lines", "fixture", "iceflow-probe-test", runID}, strings.NewReader(test.input), &out, nil)
		if (err != nil) != test.wantErr || out.Len() != 0 {
			t.Errorf("%s: output %q, err %v", test.name, out.String(), err)
		}
	}
	tenant, old, fallback, writer := uuid.New().String(), uuid.New().String(), uuid.New().String(), uuid.New().String()
	auditArgs := []string{"check-audit", base[1], base[2], runID, tenant, old, fallback, writer}
	uri := strings.TrimPrefix(target, " target=")
	record := func(req, marker, status, principal, app string) string {
		outcome := "AuthorizationPermissionMismatch"
		if status == "201" {
			outcome = "Success"
		}
		return strings.Join([]string{req, uri + marker, "PutBlob", status, outcome, "OAuth", tenant, principal, app}, "\t") + "\n"
	}
	create := record(x, a, "201", writer, clients["dispatcher"])
	deny := record(y, b, "403", old, clients["previous"])
	rollbackMarker, rollbackRequest := uuid.New().String(), uuid.New().String()
	probes := line("rollback", rollbackMarker, rollbackRequest, "denied") + dispatcher + previous
	third := record(rollbackRequest, rollbackMarker, "403", fallback, clients["rollback"])
	mapped := append(auditArgs, clients["previous"], clients["rollback"], clients["dispatcher"])
	evidence := probes + create + third + deny
	for _, test := range []struct {
		name, evidence string
		wantErr        bool
	}{
		{"Success: audit and probes match the approved clients and principals", evidence, false},
		{"Error: audit and probe agree on an unapproved application", strings.ReplaceAll(evidence, clients["previous"], uuid.New().String()), true},
	} {
		if err := run(t.Context(), mapped, strings.NewReader(test.evidence), io.Discard, nil); (err != nil) != test.wantErr {
			t.Errorf("%s: %v", test.name, err)
		}
	}
	for _, test := range []struct {
		name, rows string
		wantErr    bool
	}{
		{"Success: independent records match in different order", create + third + deny, false},
		{"Error: duplicate denial replaces other role", create + deny + deny, true},
		{"Error: denial from a different marker", create + third + record(y, a, "403", old, clients["previous"]), true},
		{"Error: application is not the workload principal", create + third + record(y, b, "403", clients["previous"], clients["previous"]), true},
		{"Error: different application used expected principal", create + third + record(y, b, "403", old, clients["dispatcher"]), true},
		{"Error: denied operation was a read", create + third + strings.Replace(deny, "PutBlob", "GetBlob", 1), true},
		{"Error: unrelated 403 in audit record", create + third + strings.Replace(deny, "AuthorizationPermissionMismatch", "AuthorizationFailure", 1), true},
		{"Error: other tenant", create + third + strings.Replace(deny, tenant, uuid.New().String(), 1), true},
		{"Error: not an OAuth operation", create + third + strings.Replace(deny, "OAuth", "SAS", 1), true},
		{"Error: dispatcher request was denied", record(x, a, "403", writer, clients["dispatcher"]) + third + deny, true},
		{"Error: missing independent records", "", true},
	} {
		var out strings.Builder
		err := run(t.Context(), auditArgs, strings.NewReader(probes+test.rows), &out, nil)
		if (err != nil) != test.wantErr || out.Len() != 0 {
			t.Errorf("%s: output %q, err %v", test.name, out.String(), err)
		}
	}
	for _, args := range [][]string{
		{base[0], base[1], base[2], runID, clients["previous"], clients["dispatcher"], clients["dispatcher"]},
		{"check-audit", base[1], base[2], runID, tenant, writer, fallback, writer},
	} {
		in := probeInput(func([]byte) (int, error) { t.Fatal("invalid role mapping read stdin"); return 0, io.EOF })
		if err := run(t.Context(), args, in, io.Discard, nil); err == nil {
			t.Error("accepted dispatcher identity as a negative control")
		}
	}
}

// probeInput supplies one controlled step of the offline evidence stream.
type probeInput func([]byte) (int, error)

// Read delegates to the controlled input step.
func (r probeInput) Read(p []byte) (int, error) { return r(p) }

// TestCheckLinesCancellation checks that a partial line returned during cancellation cannot trigger another stdin read.
func TestCheckLinesCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	calls := 0
	in := probeInput(func(p []byte) (int, error) {
		calls++
		if calls > 1 {
			return 0, io.ErrUnexpectedEOF
		}
		cancel()
		return copy(p, "role=previous"), nil
	})
	err := run(ctx, []string{"check-lines", "fixture", "iceflow-probe-test", uuid.New().String()}, in, io.Discard, nil)
	if !errors.Is(err, context.Canceled) || calls != 1 {
		t.Fatalf("canceled evidence stream: reads=%d, error=%v", calls, err)
	}
}

// probeTransport answers the HTTP request without networking.
type probeTransport func(*http.Request) (*http.Response, error)

// RoundTrip supplies the row's response without opening a connection.
func (p probeTransport) RoundTrip(r *http.Request) (*http.Response, error) { return p(r) }

// failingClose represents a complete error response whose transport cleanup failed.
type failingClose struct{ io.ReadCloser }

// refusedOutput simulates a failed evidence sink after the storage operation has already completed.
type refusedOutput struct{ err error }

// Write accepts no bytes, including when a broken sink reports no error for the short write.
func (w refusedOutput) Write([]byte) (int, error) { return 0, w.err }

// Close returns the injected cleanup failure after closing its response body.
func (c failingClose) Close() error {
	return errors.Join(c.ReadCloser.Close(), errors.New("fixture close failure"))
}

// TestProbe runs the command with the actual Blob adapter and a controlled response, checking the role
// mapping, credential selection, fresh marker, conditional request and observed answer together. Its three
// successful stdout lines must also pass the offline check for that same scope.
func TestProbe(t *testing.T) {
	t.Parallel()
	id := uuid.New().String()
	excluded, writer, runID := uuid.New().String(), uuid.New().String(), uuid.New().String()
	date := time.Date(2026, 12, 9, 12, 34, 56, 0, time.UTC)
	names := map[string]bool{}
	tests := []struct {
		name, code, id           string
		status                   int
		allow, compound, wantErr bool
	}{
		{"Success: dispatcher created marker", "", id, 201, true, false, false},
		{"Error: output failed after acknowledged create", "", id, 201, true, false, true},
		{"Error: short output after permission denial", "AuthorizationPermissionMismatch", id, 403, false, false, true},
		{"Success: identity lacks write permission", "AuthorizationPermissionMismatch", uuid.New().String(), 403, false, false, false},
		{"Success: permission denial code only in SDK error body", "AuthorizationPermissionMismatch", uuid.New().String(), 403, false, false, false},
		{"Error: old identity created marker", "", id, 201, false, false, true},
		{"Error: dispatcher lacks permission", "AuthorizationPermissionMismatch", id, 403, true, false, true},
		{"Error: denied by network policy", "AuthorizationFailure", id, 403, false, false, true},
		{"Error: caller did not authenticate", "AuthenticationFailed", id, 403, false, false, true},
		{"Error: missing request identifier", "AuthorizationPermissionMismatch", "", 403, false, false, true},
		{"Error: already occupied marker", "ConditionNotMet", id, 412, false, false, true},
		{"Error: create conflict", "BlobAlreadyExists", id, 409, false, false, true},
		{"Error: no date", "AuthorizationPermissionMismatch", id, 403, false, false, true},
		{"Error: malformed request ID", "AuthorizationPermissionMismatch", "invalid", 403, false, false, true},
		{"Error: missing success request ID", "", "", 201, true, false, true},
		{"Error: create without strong version", "", id, 201, true, false, true},
		{"Error: dated server fault", "InternalError", id, 500, false, false, true},
		{"Error: repeated success request ID", "", id, 201, true, false, true},
		{"Error: repeated denial request ID", "AuthorizationPermissionMismatch", id, 403, false, false, true},
		{"Error: ambiguous denial code", "AuthorizationPermissionMismatch", id, 403, false, false, true},
		{"Error: contradictory denial dates", "AuthorizationPermissionMismatch", id, 403, false, false, true},
		{"Error: lost response", "", "", 0, false, false, true},
		{"Error: credential unavailable before send", "", "", 0, false, false, true},
		{"Error: compound failure", "AuthorizationPermissionMismatch", id, 403, false, true, true},
	}

	var records strings.Builder
	for _, test := range tests {
		calls := 0
		wantCalls := 1
		token := probeToken{}
		if test.name == "Error: credential unavailable before send" {
			token.err, wantCalls = errors.New("fixture credential unavailable"), 0
		}
		role := "previous"
		client := excluded
		if test.allow {
			role = "dispatcher"
			client = writer
		} else if test.name == "Success: identity lacks write permission" {
			role = "rollback"
		}
		var target string
		transport := probeTransport(func(r *http.Request) (*http.Response, error) {
			calls++
			nonce, ok := strings.CutPrefix(r.URL.Path, "/iceflow-probe-test/scope-check/"+runID+"/")
			if r.Method != "PUT" || r.Header.Get("If-None-Match") != "*" || !ok || !canonicalID(nonce) || names[nonce] || r.URL.Host != "fixture.blob.core.windows.net" {
				t.Fatalf("%s: unexpected marker request", test.name)
			}
			names[nonce] = true
			target = r.URL.Scheme + "://" + r.URL.Host + r.URL.Path
			if test.status == 0 {
				return nil, io.ErrUnexpectedEOF
			}
			header := http.Header{}
			if test.name != "Error: no date" {
				header.Set("Date", date.Format(http.TimeFormat))
			}
			header.Set("x-ms-request-id", test.id)
			switch test.name {
			case "Error: repeated success request ID":
				header.Add("x-ms-request-id", test.id)
			case "Error: repeated denial request ID":
				header["x-ms-request-id"] = []string{test.id}
			}
			header.Set("x-ms-error-code", test.code)
			switch test.name {
			case "Error: ambiguous denial code":
				header.Add("x-ms-error-code", "AuthorizationFailure")
			case "Error: contradictory denial dates":
				header["date"] = []string{date.Add(-time.Hour).Format(http.TimeFormat)}
			}
			if test.status == 201 && test.name != "Error: create without strong version" {
				header.Set("ETag", `"fixture"`)
			}
			body := io.NopCloser(strings.NewReader(""))
			if test.name == "Success: permission denial code only in SDK error body" || test.name == "Error: ambiguous denial code" {
				if test.name == "Success: permission denial code only in SDK error body" {
					header.Del("x-ms-error-code")
				}
				header.Set("Content-Type", "application/xml")
				body = io.NopCloser(strings.NewReader(`<Error><Code>AuthorizationPermissionMismatch</Code><Message>fixture</Message></Error>`))
			}
			if test.compound {
				body = failingClose{body}
			}
			return &http.Response{StatusCode: test.status, Header: header, Body: body, Request: r}, nil
		})
		open := func(ctx context.Context, a blob.NewArgs, _ ...blob.Option) (*blob.Azure, error) {
			if a.CredentialMode != blob.CredentialManagedIdentity || a.ManagedIdentityClientID != client {
				t.Fatal("unexpected credential")
			}
			return blob.New(ctx, a, blob.WithCredentials(token), blob.WithTransport(transport))
		}
		var output strings.Builder
		var sink io.Writer = &output
		switch test.name {
		case "Error: output failed after acknowledged create":
			sink = refusedOutput{io.ErrClosedPipe}
		case "Error: short output after permission denial":
			sink = refusedOutput{}
		}
		err := run(t.Context(), []string{role, "fixture", "iceflow-probe-test", client, runID}, nil, sink, open)
		got := output.String()
		if (err != nil) != test.wantErr || (got == "") != test.wantErr || calls != wantCalls {
			t.Errorf("%s: observation %q, err %v, calls %d", test.name, got, err, calls)
		}
		switch test.name {
		case "Error: credential unavailable before send":
			if err == nil || !strings.Contains(err.Error(), "marker create was not dispatched; no storage permission was observed; stop this run") {
				t.Errorf("%s: wrong pre-dispatch diagnostic: %v", test.name, err)
			}
		case "Error: lost response":
			if err == nil || !strings.Contains(err.Error(), "an already-sent create may still land; stop this run") {
				t.Errorf("%s: wrong post-dispatch diagnostic: %v", test.name, err)
			}
		case "Error: output failed after acknowledged create", "Error: short output after permission denial":
			want, cause := "denied", io.ErrShortWrite
			if test.allow {
				want, cause = `created etag="fixture"`, io.ErrClosedPipe
			}
			if !errors.Is(err, cause) || !strings.Contains(err.Error(), target) ||
				!strings.Contains(err.Error(), want+" request-id="+id+" server-date="+date.Format(time.RFC3339)) || !strings.Contains(err.Error(), "stop this run") {
				t.Errorf("%s: lost storage observation or sink failure: %v", test.name, err)
			}
			if !test.allow && (err == nil || !strings.Contains(err.Error(), "status=403 code=AuthorizationPermissionMismatch")) {
				t.Errorf("%s: lost denial evidence: %v", test.name, err)
			}
		case "Error: old identity created marker":
			if err == nil || !strings.Contains(err.Error(), target) || !strings.Contains(err.Error(), "request-id="+id+" server-date="+date.Format(time.RFC3339)) {
				t.Errorf("%s: missing independent audit coordinates: %v", test.name, err)
			}
		case "Error: dispatcher lacks permission":
			denial := "denied request-id=" + id + " server-date=" + date.Format(time.RFC3339) +
				" status=403 code=AuthorizationPermissionMismatch; stop this run"
			if err == nil || !strings.Contains(err.Error(), target) || !strings.Contains(err.Error(), denial) {
				t.Errorf("%s: missing dispatcher denial or audit coordinates: %v", test.name, err)
			}
		case "Error: create without strong version", "Error: dated server fault":
			// Check the command's operator-facing diagnostic, not just its nonzero exit.
			if err == nil || !strings.Contains(err.Error(), target) || !strings.Contains(err.Error(), "the marker may exist or arrive later; stop this run") {
				t.Errorf("%s: missing marker location or stop warning: %v", test.name, err)
			}
		}
		if !test.wantErr {
			answer := "denied request-id=" + test.id
			if test.allow {
				answer = `created etag="fixture" request-id=` + id
			}
			answer += " server-date=" + date.Format(time.RFC3339)
			if !test.allow {
				answer += " status=403 code=AuthorizationPermissionMismatch"
			}
			if got != fmt.Sprintf("role=%s target=%s requested-client-id=%s %s\n", role, target, client, answer) {
				t.Errorf("%s: wrong evidence %q", test.name, got)
			}
			records.WriteString(got)
		}
	}
	if err := run(t.Context(), []string{"check-lines", "fixture", "iceflow-probe-test", runID}, strings.NewReader(records.String()), io.Discard, nil); err != nil {
		t.Fatal(err)
	}
}

// TestProbeArguments refuses ambiguous credentials and out-of-scope targets before opening a client.
func TestProbeArguments(t *testing.T) {
	t.Parallel()
	id := uuid.New().String()
	tests := []struct {
		name  string
		index int
		value string
	}{
		{"Error: unknown role", 0, "operator"},
		{"Error: account URL instead of DNS label", 1, "https://other.invalid"},
		{"Error: not a disposable container", 2, "catalog"},
		{"Error: container includes a path component", 2, "iceflow-probe-test/nested"},
		{"Error: default identity", 3, ""},
		{"Error: path supplied instead of a run UUID", 4, "../../root"},
	}
	for _, test := range tests {
		args := []string{"previous", "fixture", "iceflow-probe-test", id, id}
		args[test.index] = test.value
		open := func(context.Context, blob.NewArgs, ...blob.Option) (*blob.Azure, error) {
			t.Fatalf("%s opened a client", test.name)
			return nil, nil
		}
		var output strings.Builder
		if err := run(t.Context(), args, nil, &output, open); err == nil || output.Len() != 0 {
			t.Errorf("%s unexpectedly reported a result", test.name)
		}
	}
}
