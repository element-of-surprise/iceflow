package catalog_test

import (
	"strings"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/proto/admin"
	"github.com/element-of-surprise/iceflow/service/auth"
	"github.com/element-of-surprise/iceflow/service/authorize"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/cluster"
	"github.com/element-of-surprise/iceflow/service/engine"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/integrity"
	"github.com/element-of-surprise/iceflow/service/model"
	"github.com/element-of-surprise/iceflow/service/mutation"
	"github.com/element-of-surprise/iceflow/service/query/compile"
	"github.com/element-of-surprise/iceflow/service/tableio"
	"github.com/element-of-surprise/iceflow/service/transaction"
	"google.golang.org/protobuf/types/known/timestamppb"
)

// TestPublicationCommandReplay retains a verified commit receipt beside row-replay refusal after the original
// command deadline. No result rows are returned, and the already settled attempt needs no mutation or new attempt.
func TestPublicationCommandReplay(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	w.prepared()
	w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
	w.e.fb.clock.Advance(10 * time.Minute)
	mark := len(w.e.fb.events())
	r, found, err := w.p.s.Replay(t.Context(), w.e.access.credential(w.principal), w.cmd)
	if !found || fakeTypeOf(err) != errors.TypeUnsupportedOperation || !errors.Is(err, errors.ErrPermanent) {
		t.Fatal("expected row replay refusal", err)
	}
	if diff := ocDiff(r, ocPublished(w, w.committedResult())); diff != "" {
		t.Fatal(diff)
	}
	for _, ev := range w.e.fb.events()[mark:] {
		if ev.Kind == fakeSent && (ev.Request.Op != fakeGet || strings.HasSuffix(ev.Request.Name, "/result.pb")) {
			t.Fatal("terminal replay accessed result rows or mutated the attempt")
		}
	}
}

// TestPreparedCommandReplay checks a fresh store's exact-command replay before and after the prepared pointer is
// installed. No terminal acknowledgement is planted, and a successor can move the committed snapshot off the head.
func TestPreparedCommandReplay(t *testing.T) {
	t.Parallel()
	w := ocAdmit(t)
	w.prepared()
	for _, test := range []struct {
		name    string
		advance func()
		wantErr bool
	}{
		{"Success: original attempt pending before the pointer changes", nil, false},
		{"Error: committed receipt but no rows without terminal acknowledgement", func() { w.publish() }, true},
		{"Error: committed receipt survives a successor head", func() { w.other(w.snapshotRef()) }, true},
	} {
		if test.advance != nil {
			test.advance()
		}
		store := w.e.open().s
		mark := len(w.e.fb.events())
		got, found, err := store.Replay(t.Context(), w.e.access.credential(w.principal), w.cmd)
		want := ocPending(w)
		if test.wantErr {
			want = ocPublished(w, w.committedResult())
		}
		if !found || (err != nil) != test.wantErr || test.wantErr && (fakeTypeOf(err) != errors.TypeUnsupportedOperation || !errors.Is(err, errors.ErrPermanent)) {
			t.Fatalf("%s: found=%t err=%v", test.name, found, err)
		}
		if diff := ocDiff(got, want); diff != "" {
			t.Fatal(test.name, diff)
		}
		if err := cwReadsOnly(w.e.fb.events()[mark:]); err != nil {
			t.Fatal(test.name, err)
		}
	}
}

// TestCommandReplay checks exact identity before status reads, including for a key without any identity.
func TestCommandReplay(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	ctx, s, p := t.Context(), e.open().s, newTestPrincipal()
	cmd := rtQuery(t, p, e.fb.clock.Now().Add(time.Minute))
	cred := e.access.credential(p)
	id, err := s.Identify(ctx, catalog.IdentityArgs{Command: cmd, Credential: cred, Deadline: cmd.Deadline()})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name string
		edit func(*pb.ExecuteTransactionRequest)
		want errors.Type
	}{
		{"Success: identical pending command", nil, errors.TypeUnknown},
		{"Error: same key with changed query", func(w *pb.ExecuteTransactionRequest) {
			w.Operations[0].GetQuery().Select[0].Label = "different"
		}, errors.TypeIdempotencyMismatch},
		{"Error: same key with changed deadline", func(w *pb.ExecuteTransactionRequest) {
			w.Deadline.Seconds++
		}, errors.TypeIdempotencyMismatch},
		{"Success: unknown key creates nothing", func(w *pb.ExecuteTransactionRequest) {
			w.IdempotencyKey += "-missing"
		}, errors.TypeNotFound},
	} {
		candidate := cmd
		if test.edit != nil {
			original := cmd.Command()
			w := original.Request().Wire()
			test.edit(w)
			r, err := model.FreezeRequest(ctx, p, w)
			if err != nil {
				t.Fatal(test.name, err)
			}

			candidate, err = model.FreezeExecute(ctx, r)
			if err != nil {
				t.Fatal(test.name, err)
			}
		}
		mark := len(e.fb.events())
		got, found, err := s.Replay(ctx, cred, candidate)
		events := e.fb.events()[mark:]
		if err := cwReadsOnly(events); err != nil {
			t.Fatal(test.name, err)
		}
		if test.want == errors.TypeUnknown {
			if err != nil || !found || got.Transaction != id.Transaction || got.State.Type() != model.ExecutionResultTypePending {
				t.Fatal(test.name, got, err)
			}
			continue
		}
		missing := test.want == errors.TypeNotFound
		if found == missing || missing && err != nil || !missing && fakeTypeOf(err) != test.want ||
			got.Transaction != "" || got.Results.Len() != 0 {
			t.Fatal(test.name, got, err)
		}
		for _, ev := range events {
			if ev.Kind == fakeSent && (ev.Request.Op != fakeGet || !strings.HasSuffix(ev.Request.Name, "/identity.pb")) {
				t.Fatalf("%s: accessed storage beyond identity", test.name)
			}
		}
	}
}

// replayFrontend constructs the mutation frontend without usable write execution dependencies.
func replayFrontend(t *testing.T, store *catalog.Store, limit int64) *mutation.Service {
	t.Helper()
	args := mutation.NewArgs{
		Transactions: transaction.NewArgs{Catalog: store, Cluster: &cluster.Manager{}, Policy: &authorize.Policy{},
			Integrity: &integrity.Validator{}, ResolutionTimeout: time.Minute, TemporaryTotalBytes: 2, TemporaryHeadroomBytes: 1,
			Limits: transaction.Limits{Operations: 1, RequestBytes: limit, ResultRows: 1, ResultBytes: 1, StagingBytes: 1, Deadline: time.Minute}},
		Engine: struct{ engine.Factory }{}, Compiler: &compile.Compiler{}, Tables: &tableio.Manager{},
	}
	s, err := mutation.New(t.Context(), args)
	if err != nil {
		t.Fatal(err)
	}
	return s
}

// TestMutationReplay exercises the general mutation frontend against an actual Store without a write executor.
func TestMutationReplay(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	store, p := e.open().s, newTestPrincipal()
	ctx := auth.WithPrincipal(t.Context(), p)
	cred := e.access.credential(p)
	cmd := rtQuery(t, p, e.fb.clock.Now().Add(time.Minute))
	c := cmd.Command()
	req := c.Request().Wire()
	s := replayFrontend(t, store, 4096)
	mark := len(e.fb.events())
	got, err := s.Execute(ctx, cred, req)
	// Refusal by this frontend is not a recorded abort.
	if fakeTypeOf(err) != errors.TypeUnsupportedOperation || got.Transaction != "" || got.State != (model.ExecutionResult{}) {
		t.Fatal("absent identity", got, err)
	}
	if err := cwReadsOnly(e.fb.events()[mark:]); err != nil {
		t.Fatal(err)
	}
	id, err := store.Identify(ctx, catalog.IdentityArgs{Credential: cred, Command: cmd, Deadline: cmd.Deadline()})
	if err != nil {
		t.Fatal(err)
	}
	mark = len(e.fb.events())
	got, err = s.Execute(ctx, cred, req)
	if err != nil || got.Transaction != id.Transaction || got.State.Type() != model.ExecutionResultTypePending {
		t.Fatal("recorded command", got, err)
	}
	if err := cwReadsOnly(e.fb.events()[mark:]); err != nil {
		t.Fatal(err)
	}
	mark = len(e.fb.events())
	got, err = s.Execute(ctx, e.access.credential(newTestPrincipal()), req)
	// Another authenticated credential cannot continue this principal's command.
	if fakeTypeOf(err) != errors.TypeUnauthorized || got.Transaction != "" || len(e.fb.events()) != mark {
		t.Fatal("credential switch", got, err)
	}
}

// TestGrantReplay compares the coordinator's bounded grant request to an actual Store identity. The fresh
// credential must match the administrator principal supplied by the caller; no replay can replace grants.
func TestGrantReplay(t *testing.T) {
	t.Parallel()
	e := newGGEnv(t, ggOptions{})
	store, p := e.open().s, newTestPrincipal()
	ctx := auth.WithPrincipal(t.Context(), p)
	cred := e.access.credential(p)
	req := &admin.ReplaceGrantsRequest{
		Identity: &admin.ControlIdentity{IdempotencyKey: "replace", Deadline: timestamppb.New(e.fb.clock.Now().Add(time.Minute))},
		Grants:   &admin.GrantSet{Grants: &admin.GrantSet_NamespaceCreate{NamespaceCreate: &admin.NamespaceGrants{Namespace: "sales"}}},
	}
	size := int64(req.SizeVT())
	coordinator := replayFrontend(t, store, size).Coordinator()
	cmd, err := model.FreezeReplaceGrants(ctx, p, req)
	if err != nil {
		t.Fatal(err)
	}
	mark := len(e.fb.events())
	got, err := coordinator.ReplaceGrants(ctx, cred, req)
	if fakeTypeOf(err) != errors.TypeUnsupportedOperation || got.Transaction != "" {
		t.Fatal("absent grant identity", got, err)
	}
	if err := cwReadsOnly(e.fb.events()[mark:]); err != nil {
		t.Fatal(err)
	}
	id, err := store.Identify(ctx, catalog.IdentityArgs{Credential: cred, Command: cmd, Deadline: cmd.Deadline()})
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name, namespace string
		cred            auth.Credential
		want            errors.Type
		noIO            bool
	}{
		{"Success: exact fit returns original pending identity", "sales", cred, errors.TypeUnknown, false},
		{"Error: different target under same key", "other", cred, errors.TypeIdempotencyMismatch, false},
		{"Error: request one byte over limit", "saless", cred, errors.TypeResourceExhausted, true},
		{"Error: fresh credential proves a different principal", "sales", e.access.credential(newTestPrincipal()), errors.TypeUnauthorized, true},
	} {
		wire := req.CloneVT()
		wire.Grants.GetNamespaceCreate().Namespace = test.namespace
		mark := len(e.fb.events())
		got, err := coordinator.ReplaceGrants(ctx, test.cred, wire)
		events := e.fb.events()[mark:]
		if err := cwReadsOnly(events); err != nil || test.noIO && len(events) != 0 {
			t.Fatal(test.name, "unexpected storage access", err)
		}
		if test.want == errors.TypeUnknown {
			if err != nil || got.Transaction != id.Transaction || got.State.Type() != model.ExecutionResultTypePending {
				t.Fatal(test.name, got, err)
			}
		} else if fakeTypeOf(err) != test.want || got.Transaction != "" || got.State != (model.ExecutionResult{}) {
			t.Fatal(test.name, got, err)
		}
	}
}
