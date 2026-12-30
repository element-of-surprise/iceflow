package catalog_test

import (
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
)

// TestDispatchAttachment checks policy mismatch before I/O and exercises the per-attachment lease boundary.
// Two clients share recovery and data, not Blob-local lease IDs. Closing one does not grant the other its ID.
func TestDispatchAttachment(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	const root = "pool.pb"
	fb, targets := newFakeBlob(t, "provider", "p"), newFakeBlob(t, chScope.Container, chScope.Prefix)
	fb.seed(root, chMarshal(t, &dispatch.ScopeCells{FormatVersion: 1, Account: chScope.Account, Container: chScope.Container, Prefix: chScope.Prefix, Capacity: 100}))
	targets.seed("control/lifetimes.pb", []byte("anchor"))
	d := catalog.ProbeIdentityDomain(catalog.ProbeScopePool(fb.client("p", 1), targets.client("recovery", 1), fb.location(root), chScope, 100))
	args := catalog.ControlAttachArgs{Scope: chScope, Incarnation: uuid.New().String(), RetainedControlBytes: 100}
	store := targets.client("owner", 1)
	tests := []struct {
		name   string
		change func(*catalog.ControlAttachArgs)
	}{
		{"Error: capacity mismatch", func(a *catalog.ControlAttachArgs) { a.RetainedControlBytes++ }},
		{"Error: different prefix", func(a *catalog.ControlAttachArgs) { a.Scope.Prefix += "/other" }},
		{"Error: invalid incarnation", func(a *catalog.ControlAttachArgs) { a.Incarnation = "unknown" }},
	}
	for _, test := range tests {
		a := args
		test.change(&a)
		if c, err := catalog.ProbeBindDispatch(d, ctx, a, store); err == nil || c != nil {
			t.Fatalf("%s: bound invalid policy: %v", test.name, err)
		}
	}
	if c, err := catalog.ProbeBindDispatch(d, ctx, args, (*fakeStore)(nil)); err == nil || c != nil {
		t.Fatal("bound a legacy attachment with a typed nil target", err)
	}
	c, err := catalog.ProbeBindDispatch(d, ctx, args, store)
	if err != nil {
		t.Fatal(err)
	}
	args.Incarnation = uuid.New().String()
	other, err := catalog.ProbeBindDispatch(d, ctx, args, targets.client("other", 1))
	if err != nil {
		t.Fatal(err)
	}
	lease := blob.LeaseArgs{Location: targets.location("control/lifetimes.pb"), ID: blob.LeaseID(uuid.New()), Duration: 15 * time.Second}
	if _, err := c.AcquireLease(ctx, lease); err == nil || len(fb.journal(fakeSent, nil)) != 0 || len(targets.journal(fakeSent, nil)) != 0 {
		t.Fatal("bound client admitted before recovery or attach performed I/O")
	}
	if err := catalog.ProbeStartIdentity(d, ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.AcquireLease(ctx, lease); err != nil {
		t.Fatal(err)
	}
	if err := other.ReleaseLease(ctx, lease.Location, lease.ID); err == nil {
		t.Fatal("foreign target client released holder's lease")
	}
	if _, err := c.RenewLease(ctx, lease.Location, lease.ID); err != nil {
		t.Fatal(err)
	}
	if err := c.ReleaseLease(ctx, lease.Location, lease.ID); err != nil {
		t.Fatal(err)
	}
	before := len(targets.journal(fakeSent, nil))
	lease.Location = targets.location("maintenance/gc-lease")
	if _, err := other.AcquireLease(ctx, lease); err == nil {
		t.Fatal("unsupported anchor admitted")
	}
	if err := other.Delete(ctx, lease.Location, `"v"`); err == nil {
		t.Fatal("delete admitted")
	}
	if err := c.Close(ctx); err != nil {
		t.Fatal(err)
	}
	if _, err := c.Get(ctx, lease.Location); err == nil || len(targets.journal(fakeSent, nil)) != before {
		t.Fatal("refused operations touched target")
	}
	if err := other.Close(ctx); err != nil {
		t.Fatal(err)
	}
}
