package main

import (
	"fmt"
	"io"
	"strings"
	"time"

	"github.com/element-of-surprise/iceflow/internal/input"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/gostdlib/base/values/sizes"
)

// auditScope names the tenant and workload principal object IDs expected independently of the probe lines.
type auditScope struct {
	tenant     string
	principals map[string]string
}

// expectedClients accepts no mapping or all three approved client IDs in previous, rollback and dispatcher order.
func expectedClients(ids []string) (map[string]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) != 3 {
		return nil, errors.New("expected one client ID per role")
	}
	for _, id := range ids {
		if !canonicalID(id) {
			return nil, errors.New("expected client IDs must be canonical nonzero UUIDs")
		}
	}
	if ids[0] == ids[2] || ids[1] == ids[2] {
		return nil, errors.New("an excluded role cannot request the dispatcher client ID")
	}
	return map[string]string{"role=previous": ids[0], "role=rollback": ids[1], "role=dispatcher": ids[2]}, nil
}

// checkLines requires exactly three complete, distinct role observations at the expected run prefix.
// Neither excluded role may name the dispatcher client, but they may name the same excluded client. If clients
// is non-nil, each role must report its expected requested client ID. With audit supplied, three additional TSV
// records must match the requests and expected principals one for one. Neither input's provenance is established.
// It reads at most 64 KiB plus one overflow byte. Cancellation stops subsequent reads but cannot interrupt a blocked read.
func checkLines(ctx context.Context, in io.Reader, account, container, runID string, clients map[string]string, audit *auditScope) error {
	if !probeScope(account, container, runID) {
		return errors.New("invalid expected probe scope")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	const limit = 64 * sizes.KiB
	data, err := input.ReadLimited(ctx, in, limit+1)
	if err != nil {
		return err
	}
	if len(data) > limit {
		return errors.New("probe lines exceed 64 KiB")
	}
	text, complete := strings.CutSuffix(string(data), "\n")
	count := 3
	if audit != nil {
		count += 3
	}
	lines := strings.SplitN(text, "\n", count+1)
	if !complete || len(lines) != count {
		return fmt.Errorf("expected exactly %d newline-terminated evidence lines", count)
	}
	prefix := "target=https://" + account + ".blob.core.windows.net/" + container + "/scope-check/" + runID + "/"
	roles := map[string]string{}
	markers, requests := map[string]bool{}, map[string]bool{}
	var expected [3]string
	for i, line := range lines[:3] {
		f := strings.SplitN(line, " ", 9)
		if len(f) < 7 {
			return fmt.Errorf("incomplete probe line %d", i+1)
		}
		marker, ok := strings.CutPrefix(f[1], prefix)
		client, hasClient := strings.CutPrefix(f[2], "requested-client-id=")
		if !ok || !canonicalID(marker) || !hasClient || !canonicalID(client) {
			return fmt.Errorf("unexpected scope, marker or client ID at line %d", i+1)
		}
		if clients != nil && clients[f[0]] != client {
			return fmt.Errorf("requested client ID does not match the expected role at line %d", i+1)
		}
		var coords []string
		switch f[0] {
		case "role=dispatcher":
			etag, ok := strings.CutPrefix(f[4], "etag=")
			if len(f) != 7 || f[3] != "created" || !ok || !blob.ETag(etag).Valid() {
				return fmt.Errorf("invalid dispatcher acknowledgement at line %d", i+1)
			}
			coords = f[5:7]
		case "role=previous", "role=rollback":
			if len(f) != 8 || f[3] != "denied" || f[6] != "status=403" || f[7] != "code=AuthorizationPermissionMismatch" {
				return fmt.Errorf("invalid permission denial at line %d", i+1)
			}
			coords = f[4:6]
		default:
			return fmt.Errorf("unknown role at line %d", i+1)
		}
		id, hasID := strings.CutPrefix(coords[0], "request-id=")
		date, hasDate := strings.CutPrefix(coords[1], "server-date=")
		at, err := time.Parse(time.RFC3339, date)
		if !hasID || !canonicalID(id) || !hasDate || err != nil || at.IsZero() || at.UTC().Format(time.RFC3339) != date {
			return fmt.Errorf("invalid audit coordinates at line %d", i+1)
		}
		if roles[f[0]] != "" || markers[marker] || requests[id] {
			return fmt.Errorf("repeated role, marker or request ID at line %d", i+1)
		}
		roles[f[0]], markers[marker], requests[id] = client, true, true
		if audit != nil {
			status, outcome := "403", "AuthorizationPermissionMismatch"
			if f[0] == "role=dispatcher" {
				status, outcome = "201", "Success"
			}
			expected[i] = strings.Join([]string{id, strings.TrimPrefix(f[1], "target="), "PutBlob", status, outcome,
				"OAuth", audit.tenant, audit.principals[f[0]], client}, "\t")
		}
	}
	if roles["role=dispatcher"] == roles["role=previous"] || roles["role=dispatcher"] == roles["role=rollback"] {
		return errors.New("a negative control requested the dispatcher client ID")
	}
	for i, record := range lines[3:] {
		matched := false
		for j, want := range expected {
			if want != "" && record == want {
				expected[j] = ""
				matched = true
				break
			}
		}
		if !matched {
			return fmt.Errorf("audit record %d has no matching unused probe observation and principal", i+1)
		}
	}
	return ctx.Err()
}
