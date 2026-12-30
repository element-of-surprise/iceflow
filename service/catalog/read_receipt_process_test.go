package catalog_test

// This file shows a durable read's receipt-only lookup in a separate operating-system process after the writing
// Store closed. The parent runs an actual Store over the fake Blob backend, pins and completes a durable read
// with fixture rows, closes the Store and copies the backend's retained objects, except the read's result payload, to
// the child's standard input. The child is this test binary run again with an empty environment and only testing
// flags and a positional marker as arguments, so it shares no memory, Store, Blob backend, verifier cache or access
// provider with the parent. It rebuilds an in-memory backend from the copy, the production Ed25519 signature verifier
// from the trust root's public key alone and a fixture authenticator for the two minted bearer tokens, and makes each
// lookup with its own fresh GET-only catalog.NewMetadata reader. It is given no receipt, transaction, attempt, snapshot
// or expected value: it reports what it verified, and the parent compares that with the writer's receipt.
//
// Running the already built test binary again is the simplest real process boundary: it needs no build step, network,
// file or persistent backend. It is not a process crash, a deployment restart, live Azure, a production dispatcher or a
// production authenticator, and the copy is the fake backend's state, not a durable medium.

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/binary"
	"flag"
	"fmt"
	"io"
	"maps"
	"os"
	"os/exec"
	"reflect"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/immutable"
	"github.com/gostdlib/base/values/sizes"
	"google.golang.org/protobuf/proto"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/catalog/signature"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

const (
	// rrChild is the only positional argument of a child run. A parent run takes none, so a child never starts another.
	rrChild = "iceflow-read-receipt-child"
	// rrMagic names and versions the handoff on the child's standard input.
	rrMagic = "iceflow read-receipt handoff 1"
	// rrMaxHandoff bounds the handoff the child reads; the fixture catalog is far smaller.
	rrMaxHandoff = 16 * sizes.MiB
	// rrMaxRecords bounds the retained objects one handoff carries.
	rrMaxRecords = 4096
	// rrGuard bounds, in real time, the child's whole run, including its start under the race detector.
	rrGuard = 2 * time.Minute
)

// rrWho selects a principal for whom the parent minted a credential, or a stranger.
type rrWho uint8

const (
	// rrOwner is the principal whose durable read completed.
	rrOwner rrWho = iota
	// rrOther is another principal, granted the same rights, whose own durable read was only identified.
	rrOther
	// rrStranger presents a bearer token that the child's authenticator was never given. It owns no key.
	rrStranger
)

// rrLookup is one receipt-only lookup the child makes with a fresh reader.
type rrLookup struct {
	name string
	// who presents its credential, and key names the principal whose idempotency key is looked up.
	who, key rrWho
	// distrust has the reader trust only a public key that the child generated, not the catalog's signer.
	distrust bool
	// headCommit opts this reader into proof from an exact installed committing pointer.
	headCommit bool
	// quiet requires zero Blob requests; every other lookup must consult storage.
	quiet    bool
	wantErr  bool
	wantType errors.Type
}

// rrLookups returns the lookups both halves of TestReadReceiptProcess share: the child makes them in order and the
// parent checks what the child reports for each. A caller must see a crossed key as absent, replace an
// unauthenticated credential, and stop trusting catalog data on CorruptMetadata. Opting into publication-head
// observation must not change read receipt variants or expose the owner's receipt under another principal.
func rrLookups() []rrLookup {
	return []rrLookup{
		{name: "Success: the owner's completed durable read", who: rrOwner, key: rrOwner},
		{name: "Success: the other principal's own identified durable read is pending", who: rrOther, key: rrOther},
		{
			name: "Error: the other principal looks up the owner's key", who: rrOther, key: rrOwner,
			wantErr: true, wantType: errors.TypeNotFound,
		},
		{
			name: "Error: the owner looks up the other principal's key", who: rrOwner, key: rrOther,
			wantErr: true, wantType: errors.TypeNotFound,
		},
		{
			name: "Error: an unknown bearer token", who: rrStranger, key: rrOwner,
			quiet: true, wantErr: true, wantType: errors.TypeUnauthenticated,
		},
		{
			name: "Error: a reader that trusts a distinct signing key", who: rrOwner, key: rrOwner, distrust: true,
			wantErr: true, wantType: errors.TypeCorruptMetadata,
		},
		{name: "Success: head observation preserves read completion", who: rrOwner, key: rrOwner, headCommit: true},
		{name: "Success: head observation leaves the identified read pending", who: rrOther, key: rrOther, headCommit: true},
		{
			name: "Error: head observation does not expose another principal's read", who: rrOther, key: rrOwner,
			headCommit: true, wantErr: true, wantType: errors.TypeNotFound,
		},
	}
}

// rrUser is one principal as its client holds it: the bearer token that proves it and its idempotency key.
type rrUser struct {
	token     string
	principal model.Principal
	key       string
}

// rrRecord is one retained object, named relative to the scope's prefix, with its exact bytes.
type rrRecord struct {
	rel  string
	data []byte
}

// rrHandoff is everything the child is given: the catalog's scope and public trust root, the owner's and the other
// principal's credentials and keys, and the retained objects. It holds no receipt or value derived from one.
type rrHandoff struct {
	scope catalog.Scope
	trust ed25519.PublicKey
	// users is indexed by rrOwner and rrOther.
	users   [2]rrUser
	records []rrRecord
}

// encode frames h as uvarint-length-prefixed fields, with each principal in its protobuf encoding.
func (h rrHandoff) encode(t *testing.T) []byte {
	t.Helper()
	var b []byte
	put := func(v []byte) {
		b = binary.AppendUvarint(b, uint64(len(v)))
		b = append(b, v...)
	}
	for _, s := range []string{rrMagic, h.scope.Account, h.scope.Container, h.scope.Prefix} {
		put([]byte(s))
	}
	put(h.trust)
	for _, u := range h.users {
		p, err := proto.Marshal(testPBPrincipal(u.principal))
		if err != nil {
			t.Fatalf("encoding a handoff principal: %v", err)
		}
		put([]byte(u.token))
		put(p)
		put([]byte(u.key))
	}
	b = binary.AppendUvarint(b, uint64(len(h.records)))
	for _, r := range h.records {
		put([]byte(r.rel))
		put(r.data)
	}
	return b
}

// rrDecode parses an encoded handoff, refusing a truncated one, one with too many records or trailing bytes. The
// returned records alias b.
func rrDecode(b []byte) (rrHandoff, error) {
	var h rrHandoff
	bad := false
	next := func() []byte {
		if bad {
			return nil
		}
		n, w := binary.Uvarint(b)
		if w <= 0 || n > uint64(len(b)-w) {
			bad = true
			return nil
		}
		v := b[w : w+int(n)]
		b = b[w+int(n):]
		return v
	}
	if string(next()) != rrMagic {
		return h, fmt.Errorf("handoff does not begin with %q", rrMagic)
	}
	h.scope.Account = string(next())
	h.scope.Container = string(next())
	h.scope.Prefix = string(next())
	h.trust = ed25519.PublicKey(next())
	for i := range h.users {
		u := &h.users[i]
		u.token = string(next())
		var p pb.Principal
		if err := proto.Unmarshal(next(), &p); err != nil {
			return h, fmt.Errorf("handoff principal: %w", err)
		}
		u.principal = model.Principal{Provider: p.GetProvider(), TenantID: p.GetTenantId(), SubjectID: p.GetSubjectId()}
		u.key = string(next())
	}
	count, w := binary.Uvarint(b)
	if bad || w <= 0 || count > rrMaxRecords {
		return h, errors.New("handoff is truncated or holds too many records")
	}
	b = b[w:]
	for range count {
		var r rrRecord
		r.rel = string(next())
		r.data = next()
		h.records = append(h.records, r)
	}
	if bad || len(b) != 0 {
		return h, errors.New("handoff is truncated or has trailing bytes")
	}
	return h, nil
}

// rrTokens is the child's fixture authenticator. A bearer token proves the principal it was minted for and any other
// credential proves nothing. Like the in-process tests' rcAccess, it stands in for a production provider.
type rrTokens map[string]model.Principal

// Authenticate returns the principal that a known bearer token proves, or an Unauthenticated error.
func (a rrTokens) Authenticate(ctx context.Context, c auth.Credential) (model.Principal, error) {
	if p, ok := a[c.Token]; ok && c.Scheme == "Bearer" {
		return p, nil
	}
	return model.Principal{}, errors.ErrUnauthenticated(ctx, errors.New("read receipt child: credential proves no principal"))
}

// rrFields is what both halves compare of a receipt: its transaction, attempt, principal, state, returned batch count
// and its completion evidence: snapshot and result reference for a read or commit, plus the commit sequence,
// or the reason for an uncommitted attempt. It omits Expired, which the child
// decides with its own wall clock against fixture timestamps, and the result's Size, which persisted references omit.
func rrFields(r model.Receipt) map[string]string {
	p := r.Principal
	f := map[string]string{
		"transaction": string(r.Transaction),
		"attempt":     fmt.Sprint(r.Attempt),
		"principal":   strings.Join([]string{p.Provider, p.TenantID, p.SubjectID}, " "),
		"state":       r.State.Type().String(),
		"results":     strconv.Itoa(r.Results.Len()),
	}
	if r.State.Type() == model.ExecutionResultTypeReadComplete {
		c := r.State.ReadComplete()
		f["snapshot"] = c.Snapshot.String()
		f["result"] = fmt.Sprintf("%s %x", c.Result.Location, c.Result.Digest)
	} else if r.State.Type() == model.ExecutionResultTypePublicationComplete {
		out := r.State.PublicationComplete().Outcome
		f["outcome"] = out.Type().String()
		switch out.Type() {
		case model.TransactionResultTypeCommitted:
			c := out.Committed()
			f["snapshot"], f["sequence"] = c.Snapshot.String(), strconv.FormatUint(c.Sequence, 10)
			f["result"] = fmt.Sprintf("%s %x", c.Result.Location, c.Result.Digest)
		case model.TransactionResultTypeUncommitted:
			f["reason"] = out.Uncommitted().Reason.String()
		}
	}
	return f
}

// TestReadReceiptProcess shows that, after the writing Store closed, a separate process that holds only the
// retained Blob objects, the catalog's public trust root and its callers' credentials and keys verifies a completed
// durable read's receipt with GETs alone, without its result payload or rows, and refuses another principal's key, a
// stranger's token and a distinct trust root. The file comment describes the boundary and what it is not.
func TestReadReceiptProcess(t *testing.T) {
	switch args := flag.Args(); {
	case len(args) == 1 && args[0] == rrChild:
		rrRunChild(t, rrLookups())
		return
	case len(args) != 0:
		t.Fatalf("got positional arguments %q, want none or only the child marker", args)
	}
	t.Parallel()
	ctx := t.Context()

	e, pub, _ := signedMetadata(t)
	writer, _, _ := cursorProvider(t, e, 8)
	call := ptDurable(t, e, rcProcess{s: writer})
	other := ptDurable(t, e, rcProcess{s: writer})
	pin, err := writer.Pin(ctx, call)
	if err != nil {
		t.Fatalf("Pin: %v", err)
	}
	receipt, err := writer.CompleteRead(ctx, catalog.CompleteReadArgs{
		Pin: pin, Command: call.Command, Identity: *call.Identity, Result: pcResult(t, 2),
	})
	switch {
	case err != nil:
		t.Fatalf("CompleteRead: %v", err)
	case receipt.Transaction != call.Identity.Transaction || receipt.Attempt != pin.Registration.Attempt ||
		receipt.State.Type() != model.ExecutionResultTypeReadComplete ||
		receipt.State.ReadComplete().Snapshot != pin.View.Snapshot.GetID():
		t.Fatalf("CompleteRead: the writer's receipt does not describe its pinned read: %v", receipt)
	}
	if err := writer.Close(ctx); err != nil {
		t.Fatalf("closing the writer: %v", err)
	}

	result := receipt.State.ReadComplete().Result
	records, payload := rrRetained(t, e, e.rel(result.Location))
	if len(payload) == 0 || sha256.Sum256(payload) != result.Digest {
		t.Fatal("the writer stored no result payload matching its receipt's reference")
	}
	owner, otherPrincipal := call.Command.Principal(), other.Command.Principal()
	h := rrHandoff{scope: e.scope, trust: pub, records: records}
	h.users[rrOwner] = rrUser{token: e.access.credential(owner).Token, principal: owner, key: call.Command.Key()}
	h.users[rrOther] = rrUser{
		token: e.access.credential(otherPrincipal).Token, principal: otherPrincipal, key: other.Command.Key(),
	}

	stdout, stderr, err := rrSpawn(t, h)
	for _, u := range h.users {
		if strings.Contains(stdout, u.token) || strings.Contains(stderr, u.token) {
			t.Fatal("the child disclosed a bearer token; its output is withheld")
		}
	}
	if err != nil {
		t.Fatalf("child: %v\nstdout:\n%s\nstderr:\n%s", err, stdout, stderr)
	}

	tests := rrLookups()
	got := rrReports(t, stdout, len(tests))
	for i, test := range tests {
		var want map[string]string
		switch {
		case test.wantErr:
			want = map[string]string{"error": test.wantType.String()}
		case test.key == rrOwner:
			r := model.Receipt{Transaction: call.Identity.Transaction, Attempt: pin.Registration.Attempt, Principal: owner}
			r.State.SetReadComplete(receipt.State.ReadComplete())
			want = rrFields(r)
		default:
			r := model.Receipt{Transaction: other.Identity.Transaction, Principal: otherPrincipal}
			r.State.SetPending(model.Pending{})
			want = rrFields(r)
		}
		requests, ok := got[i]["requests"]
		delete(got[i], "requests")
		switch {
		case !ok:
			t.Errorf("%s: the child reported no lookup", test.name)
		case test.quiet && requests != "0":
			t.Errorf("%s: refused credential sent %s Blob requests, want zero", test.name, requests)
		case !test.quiet && requests == "0":
			t.Errorf("%s: lookup did not consult retained records", test.name)
		case !maps.Equal(got[i], want):
			t.Errorf("%s: the child reported %v, want %v", test.name, got[i], want)
		}
	}
}

// rrRetained copies every object of e's backend, named relative to its prefix and sorted by name, except the one at
// omit, whose bytes it returns separately, or nil when there is none.
func rrRetained(t *testing.T, e *ggEnv, omit string) ([]rrRecord, []byte) {
	t.Helper()
	e.fb.mu.Lock()
	defer e.fb.mu.Unlock()
	var out []rrRecord
	var omitted []byte
	for name, o := range e.fb.blobs {
		rel, ok := strings.CutPrefix(name, e.fb.base)
		switch {
		case !ok:
			t.Fatalf("stored blob %q is outside the scope's prefix", name)
		case rel == omit:
			omitted = slices.Clone(o.data)
		default:
			out = append(out, rrRecord{rel: rel, data: slices.Clone(o.data)})
		}
	}
	slices.SortFunc(out, func(a, b rrRecord) int { return strings.Compare(a.rel, b.rel) })
	return out, omitted
}

// rrSpawn runs this test as the child in a new process with an empty environment, the handoff on its standard input
// and only testing flags and rrChild as arguments. rrGuard bounds its context; WaitDelay bounds pipe cleanup.
func rrSpawn(t *testing.T, h rrHandoff) (stdout, stderr string, err error) {
	t.Helper()
	in := h.encode(t)
	if len(in) > rrMaxHandoff {
		t.Fatalf("the handoff's %d bytes exceed the child's bound of %d", len(in), rrMaxHandoff)
	}
	exe, err := os.Executable()
	if err != nil {
		t.Fatalf("locating the test binary: %v", err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), rrGuard)
	defer cancel()
	cmd := exec.CommandContext(ctx, exe, "-test.run=^"+regexp.QuoteMeta(t.Name())+"$", "-test.count=1",
		"-test.timeout="+(rrGuard/2).String(), rrChild)
	cmd.Env = []string{}
	cmd.Stdin = bytes.NewReader(in)
	var out, diag bytes.Buffer
	cmd.Stdout, cmd.Stderr = &out, &diag
	cmd.WaitDelay = fakeGuard
	err = cmd.Run()
	return out.String(), diag.String(), err
}

// rrReports parses the child's "rr <lookup> <field> <value>" lines into one map per lookup, ignoring the testing
// framework's own output, and fails the test on a malformed or repeated report.
func rrReports(t *testing.T, stdout string, lookups int) []map[string]string {
	t.Helper()
	got := make([]map[string]string, lookups)
	for line := range strings.Lines(stdout) {
		rest, ok := strings.CutPrefix(strings.TrimSuffix(line, "\n"), "rr ")
		if !ok {
			continue
		}
		parts := strings.SplitN(rest, " ", 3)
		if len(parts) != 3 {
			t.Fatalf("malformed child report %q", line)
		}
		i, err := strconv.Atoi(parts[0])
		if err != nil || i < 0 || i >= lookups {
			t.Fatalf("child report %q names no lookup", line)
		}
		if got[i] == nil {
			got[i] = map[string]string{}
		}
		if _, dup := got[i][parts[1]]; dup {
			t.Fatalf("child report %q repeats a field", line)
		}
		got[i][parts[1]] = parts[2]
	}
	return got
}

// rrRunChild is the child. It reads the handoff from standard input, rebuilds a backend from the retained objects alone
// and makes each lookup with its own fresh GET-only reader, reporting the receipt or the error type and how many Blob
// requests the lookup sent. A refusal must return the zero receipt, including no principal or transaction identity.
// A crossed key must consult only the identity derived from the authenticated principal and the supplied key.
// It fails if any lookup sent a request other than a GET or touched a result payload. It never reports a token.
func rrRunChild(t *testing.T, lookups []rrLookup) {
	ctx := t.Context()
	in, err := io.ReadAll(io.LimitReader(os.Stdin, rrMaxHandoff+1))
	if err != nil || len(in) > rrMaxHandoff {
		t.Fatalf("reading the handoff: %d bytes: %v", len(in), err)
	}
	h, err := rrDecode(in)
	if err != nil {
		t.Fatalf("decoding the handoff: %v", err)
	}
	fb := newFakeBlob(t, h.scope.Container, h.scope.Prefix)
	for _, r := range h.records {
		fb.seed(r.rel, r.data)
	}
	authn := rrTokens{}
	for _, u := range h.users {
		authn[u.token] = u.principal
	}
	stranger := auth.Credential{Scheme: "Bearer", Token: uuid.New().String()}

	for i, test := range lookups {
		trust := h.trust
		if test.distrust {
			trust = newTestSigner(t).pub
		}
		sigs, err := signature.New(ctx, immutable.NewSlice([]ed25519.PublicKey{trust}))
		if err != nil {
			t.Fatalf("%s: signature.New: %v", test.name, err)
		}
		client := "lookup-" + strconv.Itoa(i)
		reader, err := catalog.NewMetadata(ctx, catalog.MetadataArgs{
			Scope: h.scope, Signatures: sigs, Clock: rcClock, Authenticator: authn, Get: fb.client(client, 1).Get, ObserveHeadCommit: test.headCommit,
		})
		if err != nil {
			t.Fatalf("%s: NewMetadata: %v", test.name, err)
		}
		credential := stranger
		if test.who != rrStranger {
			credential = auth.Credential{Scheme: "Bearer", Token: h.users[test.who].token}
		}
		r, err := reader.ReadOutcome(ctx, credential, h.users[test.key].key)
		var report map[string]string
		if err != nil {
			if !reflect.ValueOf(r).IsZero() {
				t.Fatalf("%s: refused lookup returned receipt data", test.name)
			}
			report = map[string]string{"error": fakeTypeOf(err).String()}
		} else {
			report = rrFields(r)
		}
		sent := fb.journal(fakeSent, func(q fakeRequest) bool { return q.Client == client })
		if test.who != rrStranger && test.who != test.key {
			tx := fixtureHash(t, "transaction_identity", &storage.TransactionIdentityPreimage{
				FormatVersion: 1, Catalog: &storage.Scope{Account: h.scope.Account, Container: h.scope.Container, Prefix: h.scope.Prefix},
				Principal: testPBPrincipal(h.users[test.who].principal), IdempotencyKey: h.users[test.key].key,
			})
			want := fb.name(rtTxRel(model.TransactionID(tx), "identity.pb"))
			if len(sent) != 1 || sent[0].Request.Op != fakeGet || sent[0].Request.Name != want {
				t.Fatalf("%s: expected one GET of the caller-scoped identity, saw %d requests", test.name, len(sent))
			}
		}
		report["requests"] = strconv.Itoa(len(sent))
		for _, k := range slices.Sorted(maps.Keys(report)) {
			fmt.Printf("rr %d %s %s\n", i, k, report[k])
		}
	}
	if extra := fb.journal(fakeSent, func(q fakeRequest) bool {
		return q.Op != fakeGet || strings.HasSuffix(q.Name, "/result.pb") || strings.HasSuffix(q.Name, "/"+rtGate) ||
			strings.HasPrefix(q.Name, fb.name("tables")+"/")
	}); len(extra) != 0 {
		t.Errorf("the child sent requests other than GETs of catalog records: %v", extra)
	}
}
