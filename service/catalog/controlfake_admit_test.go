package catalog_test

import (
	"reflect"
	"strings"
	"testing"
	"time"
	"uuid"

	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

func TestCHFakeAttach(t *testing.T) {
	t.Parallel()

	prior := uuid.New().String()
	tests := []struct {
		name string
		// prior, when set, is an incarnation attached first.
		prior   string
		args    func(p chPolicy) catalog.ControlAttachArgs
		wantErr bool
	}{
		{
			name: "Success: the bound scope and capacity with a fresh incarnation",
			args: func(p chPolicy) catalog.ControlAttachArgs {
				return catalog.ControlAttachArgs{Scope: p.Scope, Incarnation: uuid.New().String(), RetainedControlBytes: p.Capacity}
			},
		},
		{
			name: "Error: another scope",
			args: func(p chPolicy) catalog.ControlAttachArgs {
				s := p.Scope
				s.Prefix = "other"
				return catalog.ControlAttachArgs{Scope: s, Incarnation: uuid.New().String(), RetainedControlBytes: p.Capacity}
			},
			wantErr: true,
		},
		{
			name: "Error: a capacity other than the scope policy's",
			args: func(p chPolicy) catalog.ControlAttachArgs {
				return catalog.ControlAttachArgs{Scope: p.Scope, Incarnation: uuid.New().String(), RetainedControlBytes: p.Capacity - 1}
			},
			wantErr: true,
		},
		{
			name: "Error: the nil incarnation",
			args: func(p chPolicy) catalog.ControlAttachArgs {
				return catalog.ControlAttachArgs{Scope: p.Scope, Incarnation: uuid.Nil().String(), RetainedControlBytes: p.Capacity}
			},
			wantErr: true,
		},
		{
			name: "Error: a non-canonical incarnation",
			args: func(p chPolicy) catalog.ControlAttachArgs {
				return catalog.ControlAttachArgs{Scope: p.Scope, Incarnation: strings.ToUpper(uuid.New().String()), RetainedControlBytes: p.Capacity}
			},
			wantErr: true,
		},
		{
			name:  "Error: an incarnation that already attached",
			prior: prior,
			args: func(p chPolicy) catalog.ControlAttachArgs {
				return catalog.ControlAttachArgs{Scope: p.Scope, Incarnation: prior, RetainedControlBytes: p.Capacity}
			},
			wantErr: true,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		if test.prior != "" {
			args := catalog.ControlAttachArgs{Scope: chScope, Incarnation: test.prior, RetainedControlBytes: e.d.policy.Capacity}
			if _, err := e.d.Attach(args); err != nil {
				t.Fatalf("TestCHFakeAttach(%s): attaching the prior incarnation: %v", test.name, err)
			}
		}
		c, err := e.d.Attach(test.args(e.d.policy))
		if msg := chCheckErr(err, test.wantErr, errors.TypeInvalidArgument, chPermanent); msg != "" {
			t.Errorf("TestCHFakeAttach(%s): %s", test.name, msg)
			continue
		}
		if n := len(e.fb.events()); n != 0 {
			t.Errorf("TestCHFakeAttach(%s): Attach journaled %d Blob events, want none", test.name, n)
		}
		if err != nil {
			continue
		}
		if err := c.Close(t.Context()); err != nil {
			t.Errorf("TestCHFakeAttach(%s): Close: %v", test.name, err)
		}
	}
}

func TestCHFakeWriteRefused(t *testing.T) {
	t.Parallel()

	const roots = "control/roots/a.pb"
	data := chBytes(100, 'a')
	zero := catalog.ControlWork{}
	growth := func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
		return chW(zero, catalog.ControlNewGrowth, nil, e.create(roots, data))
	}
	tests := []struct {
		name string
		edit func(*chPolicy)
		// noRefresh leaves the scope unobserved; advance then ages the observation.
		noRefresh bool
		advance   time.Duration
		// setup runs after the observation, before the refused write's baseline is taken.
		setup    func(t *testing.T, e chEnv, c *chClient)
		write    func(e chEnv, tx model.TransactionID) catalog.ControlWrite
		wantType errors.Type
		perm     chPerm
	}{
		{
			name: "Error: the nil operation ID",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				w := growth(e, tx)
				w.ID = uuid.Nil()
				return w
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: an unknown use",
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlUseUnknown, nil, e.create(roots, data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: an attempt without a transaction",
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Attempt: 1}, catalog.ControlNewGrowth, chBegin(10), e.create(roots, data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a required write that begins its work",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx}, catalog.ControlRequired, chBegin(10), e.create(chTxRel(tx, "identity.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a Begin on zero work",
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlNewGrowth, chBegin(10), e.create(roots, data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a completion budget beyond the scope's capacity",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx}, catalog.ControlNewGrowth, chBegin(8*sizes.MiB+1), e.create(chTxRel(tx, "identity.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a negative completion budget",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx}, catalog.ControlNewGrowth, chBegin(-1), e.create(chTxRel(tx, "identity.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a body shorter than its Size",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				w := growth(e, tx)
				w.Put.Size++
				return w
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a body that does not match its SHA256",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				w := growth(e, tx)
				w.Put.Body = &chBody{data: chBytes(100, 'b')}
				return w
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a write without a condition",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				w := growth(e, tx)
				w.Put.IfNoneMatch = false
				return w
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a location outside the scope",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				w := growth(e, tx)
				w.Put.Location = "az://other/cat/" + roots
				return w
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a destination outside the counted control prefixes",
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlNewGrowth, nil, e.create("tables/sales/x.pb", data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a work writing another transaction's directory",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx}, catalog.ControlNewGrowth, chBegin(10), e.create(chTxRel(chNewTx(), "identity.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: an attempt writing another attempt's directory",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx, Attempt: 1}, catalog.ControlNewGrowth, chBegin(10), e.create(chTxRel(tx, "attempts/2/intent.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: zero work writing a transaction's directory",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlNewGrowth, nil, e.create(chTxRel(tx, "identity.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a zero-work required write to a name that is not a scope anchor",
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlRequired, nil, e.create(roots, data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: a required write for a work never begun",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx, Attempt: 1}, catalog.ControlRequired, nil, e.create(chTxRel(tx, "status.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name: "Error: new growth for a work never begun",
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx, Attempt: 1}, catalog.ControlNewGrowth, nil, e.create(chTxRel(tx, "attempts/1/intent.pb"), data))
			},
			wantType: errors.TypeInvalidArgument, perm: chPermanent,
		},
		{
			name:      "Error: new growth before any observation",
			noRefresh: true,
			write:     growth,
			wantType:  errors.TypeTemporaryUnavailable, perm: chRetryable,
		},
		{
			name:     "Error: new growth on an observation older than CutTTL",
			advance:  chTTL + time.Second,
			write:    growth,
			wantType: errors.TypeTemporaryUnavailable, perm: chRetryable,
		},
		{
			name: "Error: new growth beyond the retained capacity",
			edit: chTight(1000),
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlNewGrowth, nil, e.create(roots, chBytes(901, 'a')))
			},
			wantType: errors.TypeResourceExhausted, perm: chRetryable,
		},
		{
			name: "Error: a completion budget that does not fit beside its write",
			edit: chTight(1000),
			write: func(e chEnv, tx model.TransactionID) catalog.ControlWrite {
				return chW(catalog.ControlWork{Transaction: tx}, catalog.ControlNewGrowth, chBegin(801), e.create(chTxRel(tx, "identity.pb"), data))
			},
			wantType: errors.TypeResourceExhausted, perm: chRetryable,
		},
		{
			name: "Error: new growth beyond the unreserved pending operations",
			edit: func(p *chPolicy) { p.MaxPendingOps, p.ReservedOps = 2, 1 },
			setup: func(t *testing.T, e chEnv, c *chClient) {
				e.fb.arm(fakeFault{Match: e.fb.on(fakePut, "control/roots/p.pb"), Reply: fakeLost})
				w := chW(zero, catalog.ControlNewGrowth, nil, e.create("control/roots/p.pb", data))
				if _, err := c.Write(t.Context(), w); e.opState(w.ID) != chPending {
					t.Fatalf("TestCHFakeWriteRefused: the setup write is %v (%v), want pending", e.opState(w.ID), err)
				}
			},
			write:    growth,
			wantType: errors.TypeResourceExhausted, perm: chRetryable,
		},
		{
			name:     "Error: new growth beyond the unreserved pending bytes",
			edit:     func(p *chPolicy) { p.MaxPendingBytes, p.ReservedBytes = 1000, 901 },
			write:    growth,
			wantType: errors.TypeResourceExhausted, perm: chRetryable,
		},
		{
			name: "Error: required growth beyond its anchor's pool",
			edit: chTight(1000),
			write: func(e chEnv, _ model.TransactionID) catalog.ControlWrite {
				return chW(zero, catalog.ControlRequired, nil, e.create(chLifetimes, chBytes(101, 'l')))
			},
			wantType: errors.TypeResourceExhausted, perm: chRetryable,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, test.edit)
		c := e.attach(t)
		if !test.noRefresh {
			e.refresh(t, c)
		}
		if test.advance > 0 {
			e.fb.clock.Advance(test.advance)
		}
		if test.setup != nil {
			test.setup(t, e, c)
		}
		before, puts := e.d.state(), e.puts("")
		w := test.write(e, chNewTx())
		_, err := c.Write(t.Context(), w)
		if msg := chCheckErr(err, true, test.wantType, test.perm); msg != "" {
			t.Errorf("TestCHFakeWriteRefused(%s): %s", test.name, msg)
			continue
		}
		if n := e.puts("") - puts; n != 0 {
			t.Errorf("TestCHFakeWriteRefused(%s): the refused write sent %d Puts, want none", test.name, n)
		}
		if _, ok := e.d.op(w.ID); ok {
			t.Errorf("TestCHFakeWriteRefused(%s): the refused write was recorded", test.name)
		}
		if _, ok := e.d.work(w.Work); ok && w.Work != (catalog.ControlWork{}) {
			t.Errorf("TestCHFakeWriteRefused(%s): the refused write enrolled work %+v", test.name, w.Work)
		}
		if after := e.d.state(); !reflect.DeepEqual(after, before) {
			t.Errorf("TestCHFakeWriteRefused(%s): the refusal changed the accounting from %+v to %+v", test.name, before, after)
		}
	}
}

// TestCHFakeWriteAdmitted is TestCHFakeWriteRefused's positive control: its unmodified write is admitted and charged,
// also on an observation exactly CutTTL old and when it exactly fills the tight capacity its 901-byte row exceeds.
func TestCHFakeWriteAdmitted(t *testing.T) {
	t.Parallel()

	const roots = "control/roots/a.pb"
	tests := []struct {
		name    string
		edit    func(*chPolicy)
		advance time.Duration
		size    int
	}{
		{name: "Success: the refusal rows' unmodified new growth", size: 100},
		{name: "Success: new growth on an observation exactly CutTTL old", advance: chTTL, size: 100},
		{name: "Success: new growth that exactly fills the retained capacity", edit: chTight(1000), size: 900},
	}

	for _, test := range tests {
		e := newCHEnv(t, test.edit)
		c := e.attach(t)
		e.refresh(t, c)
		if test.advance > 0 {
			e.fb.clock.Advance(test.advance)
		}
		before, puts := e.d.state(), e.puts(roots)
		w := chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, e.create(roots, chBytes(test.size, 'a')))
		if _, err := c.Write(t.Context(), w); err != nil {
			t.Errorf("TestCHFakeWriteAdmitted(%s): %v", test.name, err)
			continue
		}
		if n := e.puts(roots) - puts; n != 1 {
			t.Errorf("TestCHFakeWriteAdmitted(%s): sent %d Puts, want 1", test.name, n)
		}
		if op, ok := e.d.op(w.ID); !ok || op.State != chApplied || op.Envelope != int64(test.size) {
			t.Errorf("TestCHFakeWriteAdmitted(%s): got operation %v %v with envelope %d, want applied with %d",
				test.name, ok, op.State, op.Envelope, test.size)
		}
		if grown := e.d.state().Settled - before.Settled; grown != int64(test.size) {
			t.Errorf("TestCHFakeWriteAdmitted(%s): settled %d bytes of growth, want %d", test.name, grown, test.size)
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeWriteAdmitted(%s): %s", test.name, msg)
		}
	}
}

func TestCHFakeEnvelope(t *testing.T) {
	t.Parallel()

	const written = "control/roots/w.pb"
	tests := []struct {
		name string
		// put is the measured write; listed is the listed lifetimes version and mine the version the dispatcher wrote.
		put      func(e chEnv, listed, mine blob.ETag) blob.PutArgs
		want     int64
		wantErr  bool
		wantType errors.Type
	}{
		{
			name: "Success: a create is charged its size",
			put:  func(e chEnv, _, _ blob.ETag) blob.PutArgs { return e.create("control/roots/a.pb", chBytes(150, 'a')) },
			want: 150,
		},
		{
			name: "Success: a replacement of a listed version is charged its growth",
			put: func(e chEnv, listed, _ blob.ETag) blob.PutArgs {
				return e.replace(chLifetimes, chBytes(150, 'l'), listed)
			},
			want: 50,
		},
		{
			name: "Success: a shrinking replacement of a listed version is charged nothing",
			put: func(e chEnv, listed, _ blob.ETag) blob.PutArgs {
				return e.replace(chLifetimes, chBytes(60, 'l'), listed)
			},
			want: 0,
		},
		{
			name: "Success: a replacement of a version the dispatcher wrote is charged its growth",
			put:  func(e chEnv, _, mine blob.ETag) blob.PutArgs { return e.replace(written, chBytes(120, 'w'), mine) },
			want: 20,
		},
		{
			name: "Error: a replacement of an unknown version the backend refuses is still charged its size",
			put: func(e chEnv, _, _ blob.ETag) blob.PutArgs {
				return e.replace(chLifetimes, chBytes(150, 'l'), chUnknownETag)
			},
			want: 150, wantErr: true, wantType: errors.TypePreconditionFailed,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, nil)
		listed := e.fb.seed(chLifetimes, chBytes(100, 'l'))
		c := e.attach(t)
		e.refresh(t, c)
		mine := e.write(t, c, chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, e.create(written, chBytes(100, 'w')))).ETag
		w := chW(catalog.ControlWork{}, catalog.ControlNewGrowth, nil, test.put(e, listed, mine))
		_, err := c.Write(t.Context(), w)
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeEnvelope(%s): %s", test.name, msg)
		}
		op, ok := e.d.op(w.ID)
		switch {
		case !ok:
			t.Errorf("TestCHFakeEnvelope(%s): the write was not admitted", test.name)
		case op.Envelope != test.want:
			t.Errorf("TestCHFakeEnvelope(%s): got envelope %d, want %d", test.name, op.Envelope, test.want)
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeEnvelope(%s): %s", test.name, msg)
		}
	}
}
