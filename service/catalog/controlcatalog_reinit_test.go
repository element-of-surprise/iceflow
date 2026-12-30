package catalog_test

import (
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
)

// chCatalogTags returns the ETag of every blob stored under the layout-relative directory dir.
func chCatalogTags(fb *fakeBlob, dir string) map[string]blob.ETag {
	prefix := fb.name(dir) + "/"
	fb.mu.Lock()
	defer fb.mu.Unlock()
	out := map[string]blob.ETag{}
	for name, o := range fb.blobs {
		if strings.HasPrefix(name, prefix) {
			out[name] = o.etag
		}
	}
	return out
}

// chCatalogReconcile reconciles work through a newly attached client, as a later process does, and closes it.
func chCatalogReconcile(t *testing.T, d *chDispatcher, work catalog.ControlWork) error {
	c, err := d.Attach(catalog.ControlAttachArgs{
		Scope: d.policy.Scope, Incarnation: uuid.New().String(), RetainedControlBytes: d.policy.Capacity,
	})
	if err != nil {
		return err
	}
	rerr := c.Reconcile(t.Context(), work)
	if err := c.Close(t.Context()); err != nil {
		return err
	}
	return rerr
}

// TestCHCatalogReidentify identifies a command, reconciles its identity initialization, Work{T, 0}, which retires
// the initialization's unused reserve on the matching identity and status, and identifies the same command again.
// The locked contract allows that Reconcile, and the repeated Identify is valid: it must return the stored identity,
// with its admitted deadline, and create nothing. Its identity create, which Begins Work{T, 0} again, and its status
// create are both answered as existing; the dispatcher must admit that fresh Begin normally, funding its budget again,
// and a further Reconcile must retire it again. The frozen command, RequestedDeadline included, is identical across
// both calls; only the admitted deadline requested through IdentityArgs varies.
func TestCHCatalogReidentify(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// advance moves the clock before the second Identify, whose admitted deadline is deadline after the first's
		// clock; a fresh admission would store a different deadline than the first call's five minutes.
		advance  time.Duration
		deadline time.Duration
		// own would mark a second Identify that took the first-write path. None does: a byte-identical identity
		// found by read-back, as at the first's instant, is existing and its status create begins with nothing more.
		own bool
	}{
		{
			name:    "Success: the same command and deadline later return the stored identity",
			advance: 10 * time.Second, deadline: 5 * time.Minute,
		},
		{
			name:    "Success: an earlier deadline later still returns the stored identity and its admitted deadline",
			advance: 10 * time.Second, deadline: 4 * time.Minute,
		},
		{
			name:     "Success: the same command and deadline at the same instant re-create nothing and spend the re-enrolled budget",
			deadline: 5 * time.Minute,
		},
	}

	for _, test := range tests {
		e := newRCEnv(t, rcOptions{})
		p := e.open()
		e.bootstrap(p)
		principal := newTestPrincipal()
		now := e.fb.clock.Now()
		cmd := rcDrain(t, principal, "node-a", now.Add(9*time.Minute))
		e.access.policy.allow(principal, cmd.Kind())
		first, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
			Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(5 * time.Minute),
		})
		if err != nil {
			t.Errorf("TestCHCatalogReidentify(%s): the first Identify: %v", test.name, err)
			continue
		}
		work := catalog.ControlWork{Transaction: first.Transaction}
		dir := "transactions/" + string(first.Transaction)
		rel := func(name string) string { return dir + "/" + name }

		held, _ := e.control.work(work)
		enrolled := e.control.state()
		if err := chCatalogReconcile(t, e.control, work); err != nil {
			t.Errorf("TestCHCatalogReidentify(%s): Reconcile: %v", test.name, err)
			continue
		}
		retired := e.control.state()
		if w, _ := e.control.work(work); !w.Retired || w.Remaining != 0 || retired.Reserved != enrolled.Reserved-held.Remaining {
			t.Errorf("TestCHCatalogReidentify(%s): precondition: Reconcile left the initialization retired %t with %d left and reserved %d, want it retired with none left and reserved %d",
				test.name, w.Retired, w.Remaining, retired.Reserved, enrolled.Reserved-held.Remaining)
			continue
		}
		tags := chCatalogTags(e.fb, dir)
		identity, _ := e.fb.object(rel("identity.pb"))
		status, _ := e.fb.object(rel("status.pb"))
		puts := map[string]int{}
		for _, name := range []string{"identity.pb", "status.pb"} {
			puts[name] = len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel(name))))
		}

		e.fb.clock.Advance(test.advance)
		second, err := p.s.Identify(t.Context(), catalog.IdentityArgs{
			Command: cmd, Credential: e.access.credential(principal), Deadline: now.Add(test.deadline),
		})
		if err != nil {
			t.Errorf("TestCHCatalogReidentify(%s): the second Identify: got err == %v, want err == nil", test.name, err)
			continue
		}
		want, got := first, second
		want.Existing, want.Deadline, got.Deadline = true, time.Time{}, time.Time{}
		if test.own {
			want.Existing = got.Existing
		}
		if got != want || !second.Deadline.Equal(first.Deadline) {
			t.Errorf("TestCHCatalogReidentify(%s): got identity %+v, want the stored %+v (as existing unless own %t)", test.name, second, first, test.own)
		}

		if after := chCatalogTags(e.fb, dir); len(after) != len(tags) {
			t.Errorf("TestCHCatalogReidentify(%s): the transaction holds %d blobs, want the same %d", test.name, len(after), len(tags))
		} else {
			for name, tag := range tags {
				if after[name] != tag {
					t.Errorf("TestCHCatalogReidentify(%s): %s changed from ETag %s to %s, want it untouched", test.name, name, tag, after[name])
				}
			}
		}
		for _, r := range []struct {
			name string
			data []byte
		}{{"identity.pb", identity.Data}, {"status.pb", status.Data}} {
			if o, _ := e.fb.object(rel(r.name)); string(o.Data) != string(r.data) {
				t.Errorf("TestCHCatalogReidentify(%s): %s changed, want its bytes untouched", test.name, r.name)
			}
			if n := len(e.fb.journal(fakeSent, e.fb.on(fakePut, rel(r.name)))) - puts[r.name]; n != 1 {
				t.Errorf("TestCHCatalogReidentify(%s): the second Identify sent %d Puts of %s, want one", test.name, n, r.name)
			}
			ops := chCatalogOps(e.control, rel(r.name))
			if len(ops) != 2 {
				t.Errorf("TestCHCatalogReidentify(%s): %d writes of %s recorded, want two", test.name, len(ops), r.name)
				continue
			}
			if last := ops[1]; last.State != chCharged || last.Err == nil || last.Sends != 1 {
				t.Errorf("TestCHCatalogReidentify(%s): %d writes of %s recorded, the last %v with error %v after %d sends, want two, the last a create answered as existing and charged after one send",
					test.name, len(ops), r.name, last.State, last.Err, last.Sends)
			}
		}

		reenrolled := e.control.state()
		initial := int64(len(status.Data))
		// The identity create Begins Work{T, 0} with the status's size; the status create then either Begins with
		// nothing more or, on the first-write path, spends that budget as a required write.
		wantStatus, left := chOp{Use: catalog.ControlNewGrowth, Begins: true}, initial
		if test.own {
			wantStatus, left = chOp{Use: catalog.ControlRequired}, 0
		}
		classes := []struct {
			name string
			want chOp
		}{{"identity.pb", chOp{Use: catalog.ControlNewGrowth, Begins: true, Budget: initial}}, {"status.pb", wantStatus}}
		for _, c := range classes {
			ops := chCatalogOps(e.control, rel(c.name))
			if len(ops) != 2 {
				continue
			}
			if last := ops[1]; last.Use != c.want.Use || last.Begins != c.want.Begins || last.Budget != c.want.Budget {
				t.Errorf("TestCHCatalogReidentify(%s): the second %s create was %v, Begin %t of %d, want %v, Begin %t of %d",
					test.name, c.name, last.Use, last.Begins, last.Budget, c.want.Use, c.want.Begins, c.want.Budget)
			}
		}
		wantReserved := retired.Reserved + left
		if w, _ := e.control.work(work); w.Retired || w.Remaining != left || reenrolled.Reserved != wantReserved {
			t.Errorf("TestCHCatalogReidentify(%s): got the initialization retired %t with %d left and reserved %d, want it begun again with %d of its %d bytes left and reserved %d",
				test.name, w.Retired, w.Remaining, reenrolled.Reserved, left, initial, wantReserved)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogReidentify(%s): %s", test.name, msg)
		}

		if err := chCatalogReconcile(t, e.control, work); err != nil {
			t.Errorf("TestCHCatalogReidentify(%s): the second Reconcile: %v", test.name, err)
		}
		if w, _ := e.control.work(work); !w.Retired || w.Remaining != 0 || e.control.state().Reserved != retired.Reserved {
			t.Errorf("TestCHCatalogReidentify(%s): the second Reconcile left the initialization retired %t with %d left and reserved %d, want it retired again and reserved %d",
				test.name, w.Retired, w.Remaining, e.control.state().Reserved, retired.Reserved)
		}
		if msg := chCheckBound(e.control); msg != "" {
			t.Errorf("TestCHCatalogReidentify(%s): after the second Reconcile: %s", test.name, msg)
		}
		for _, line := range rcBodies(e) {
			t.Errorf("TestCHCatalogReidentify(%s): %s", test.name, line)
		}
	}
}
