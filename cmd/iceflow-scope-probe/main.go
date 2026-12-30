// Command iceflow-scope-probe checks one conditional marker create from a specified user-assigned managed
// identity in a disposable Azure public-cloud container, or checks saved probe lines and audit coordinates offline.
// It never provisions resources or changes a catalog.
package main

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/signal"
	"regexp"
	"strings"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// main runs only an explicitly named probe. The successful dispatcher create leaves its marker in place.
func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt)
	defer stop()
	if err := run(ctx, os.Args[1:], os.Stdin, os.Stdout, blob.New); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

// accountName restricts the bearer-token destination to a single public Azure storage account DNS label.
var accountName = regexp.MustCompile(`^[a-z0-9]{3,24}$`)

// opener constructs the probe's storage client after validating the arguments.
type opener func(context.Context, blob.NewArgs, ...blob.Option) (*blob.Azure, error)

// run checks saved lines without opening a client, or probes with managed identity only. Each live invocation
// conditionally creates its own fresh marker, regardless of order.
// If the evidence line cannot be delivered in full, the error preserves the observed outcome; no write is retried.
func run(ctx context.Context, args []string, in io.Reader, out io.Writer, open opener) error {
	if len(args) > 0 && args[0] == "check-audit" {
		if len(args) != 8 && len(args) != 11 {
			return errors.New("usage: iceflow-scope-probe check-audit ACCOUNT CONTAINER RUN-UUID TENANT-ID PREVIOUS-OBJECT-ID ROLLBACK-OBJECT-ID DISPATCHER-OBJECT-ID [PREVIOUS-CLIENT-ID ROLLBACK-CLIENT-ID DISPATCHER-CLIENT-ID] < evidence")
		}
		for _, id := range args[4:8] {
			if !canonicalID(id) {
				return errors.New("expected tenant and principal object IDs must be canonical nonzero UUIDs")
			}
		}
		if args[5] == args[7] || args[6] == args[7] {
			return errors.New("an excluded role cannot use the dispatcher principal")
		}
		audit := auditScope{tenant: args[4], principals: map[string]string{
			"role=previous": args[5], "role=rollback": args[6], "role=dispatcher": args[7],
		}}
		clients, err := expectedClients(args[8:])
		if err != nil {
			return err
		}
		return checkLines(ctx, in, args[1], args[2], args[3], clients, &audit)
	}
	if len(args) > 0 && args[0] == "check-lines" {
		if len(args) != 4 && len(args) != 7 {
			return errors.New("usage: iceflow-scope-probe check-lines ACCOUNT DISPOSABLE-CONTAINER RUN-UUID [PREVIOUS-CLIENT-ID ROLLBACK-CLIENT-ID DISPATCHER-CLIENT-ID] < probe-lines")
		}
		clients, err := expectedClients(args[4:])
		if err != nil {
			return err
		}
		return checkLines(ctx, in, args[1], args[2], args[3], clients, nil)
	}
	if len(args) != 5 {
		return errors.New("usage: iceflow-scope-probe previous|rollback|dispatcher ACCOUNT DISPOSABLE-CONTAINER MANAGED-IDENTITY-CLIENT-ID RUN-UUID")
	}
	role, account, container, clientID, runID := args[0], args[1], args[2], args[3], args[4]
	if role != "previous" && role != "rollback" && role != "dispatcher" {
		return errors.New("unknown probe role")
	}
	if !probeScope(account, container, runID) || !canonicalID(clientID) {
		return errors.New("need an Azure account name, an iceflow-probe-* container, and two canonical nonzero UUIDs")
	}
	store, err := open(ctx, blob.NewArgs{AccountURL: "https://" + account + ".blob.core.windows.net", Container: container,
		CredentialMode: blob.CredentialManagedIdentity, ManagedIdentityClientID: clientID, UploadTimeout: 30 * time.Second, LeaseAcquisitions: 1})
	if err != nil {
		return err
	}
	name := "scope-check/" + runID + "/" + uuid.New().String()
	target := fmt.Sprintf("role=%s target=https://%s.blob.core.windows.net/%s/%s requested-client-id=%s", role, account, container, name, clientID)
	result, err := store.Put(ctx, blob.PutArgs{Location: name, Body: emptyBody{}, SHA256: sha256.Sum256(nil), IfNoneMatch: true})
	answer, err := observation(role == "dispatcher", result, err)
	if err != nil {
		return fmt.Errorf("%s: %w", target, err)
	}
	line := target + " " + answer + "\n"
	n, err := io.WriteString(out, line)
	if err == nil && n != len(line) {
		err = io.ErrShortWrite
	}
	if err != nil {
		return fmt.Errorf("%s %s; could not report the complete observation; stop this run: %w", target, answer, err)
	}
	return nil
}

// probeScope accepts one literal public-cloud account and disposable Azure container under a canonical run ID.
func probeScope(account, container, runID string) bool {
	if !accountName.MatchString(account) || !strings.HasPrefix(container, "iceflow-probe-") ||
		len(container) > 63 || strings.HasSuffix(container, "-") || strings.Contains(container, "--") || !canonicalID(runID) {
		return false
	}
	for _, c := range container {
		if !(c >= 'a' && c <= 'z' || c >= '0' && c <= '9' || c == '-') {
			return false
		}
	}
	return true
}

// canonicalID checks the UUID spelling without normalizing the caller's claimed identity or run.
func canonicalID(s string) bool {
	id, err := uuid.Parse(s)
	return err == nil && id != uuid.Nil() && id.String() == s
}

// emptyBody supplies the verified EOF of the probe's empty marker.
type emptyBody struct{}

// ReadContext returns no bytes and preserves cancellation before EOF.
func (emptyBody) ReadContext(ctx context.Context, _ []byte) (int, error) {
	if err := ctx.Err(); err != nil {
		return 0, err
	}
	return 0, io.EOF
}

// observation accepts only the expected dispatched create acknowledgement or the adapter's direct Azure
// permission denial, retaining its HTTP status and Azure code. Both require a request ID for audit correlation.
// A direct permission denial of the dispatcher remains an error with audit coordinates. A login failure, generic
// 403, unrelated condition, or compound error cannot pass. An unsent request is not a denial; a sent request with
// no dated reply may still land. An unauditable ack is still a create.
func observation(allow bool, r blob.WriteResult, err error) (string, error) {
	if !r.Timing.Dispatched {
		return "", errors.Join(errors.New("marker create was not dispatched; no storage permission was observed; stop this run"), err)
	}
	if r.Timing.Server.IsZero() {
		return "", errors.Join(errors.New("no dated Azure response to the marker create; an already-sent create may still land; stop this run"), err)
	}
	if err == nil {
		if !r.ETag.Valid() {
			return "", errors.New("missing strong marker version")
		}
		if !allow {
			if canonicalID(r.RequestID) {
				return "", fmt.Errorf("unexpected write access: marker created etag=%s request-id=%s server-date=%s; stop this run",
					r.ETag, r.RequestID, r.Timing.Server.UTC().Format(time.RFC3339))
			}
			return "", fmt.Errorf("unexpected write access: marker created etag=%s server-date=%s without a usable audit request ID; stop this run",
				r.ETag, r.Timing.Server.UTC().Format(time.RFC3339))
		}
		if !canonicalID(r.RequestID) {
			return "", fmt.Errorf("marker created etag=%s server-date=%s without a usable audit request ID; stop this run",
				r.ETag, r.Timing.Server.UTC().Format(time.RFC3339))
		}
		return fmt.Sprintf("created etag=%s request-id=%s server-date=%s", r.ETag, r.RequestID, r.Timing.Server.UTC().Format(time.RFC3339)), nil
	}
	if errors.Type(errors.Details(err).GetKind()) == errors.TypeIndeterminateCommit {
		return "", fmt.Errorf("marker create is indeterminate; the marker may exist or arrive later; stop this run: %w", err)
	}
	if r.ETag == "" {
		if e, ok := err.(errors.Error); ok && e.Category == errors.CatAuthentication && e.Type == errors.TypeUnauthorized {
			if joined, ok := e.Msg.(interface{ Unwrap() []error }); ok {
				causes := joined.Unwrap()
				if len(causes) == 2 && causes[1] == errors.ErrPermanent {
					if response, ok := causes[0].(*blob.ResponseError); ok && response != nil && response.StatusCode == 403 &&
						response.Code == "AuthorizationPermissionMismatch" && canonicalID(response.RequestID) {
						line := fmt.Sprintf("denied request-id=%s server-date=%s status=%d code=%s",
							response.RequestID, r.Timing.Server.UTC().Format(time.RFC3339), response.StatusCode, response.Code)
						if allow {
							return "", fmt.Errorf("dispatcher marker create %s; stop this run: %w", line, err)
						}
						return line, nil
					}
				}
			}
		}
	}
	return "", fmt.Errorf("marker create did not establish the expected permission: %w", err)
}
