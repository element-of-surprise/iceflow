package cache

import (
	"bytes"
	"fmt"
	"slices"
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/internal/disk"
	"github.com/gostdlib/base/values/chans"
)

// tenant is one entry of a budget test, alone in its own private directory and alone charged to its own Ledger, so
// that the test checks its file and its charge apart from every other entry's.
type tenant struct {
	// dir is the directory that holds the entry's staging file beside the sentinel.
	dir string
	// l is the Ledger that only the entry's File is charged to.
	l disk.Ledger
	// content is the entry's bytes.
	content []byte
	// e is the entry, whose eviction the test owes.
	e *entry
}

// newTenant returns a tenant whose entry grants at most handles open handles over a fresh staging File that holds 300
// bytes of data from seed, failing the test if it cannot.
func newTenant(t *testing.T, seed byte, handles int) tenant {
	t.Helper()
	dir, l, content := scratch(t), ledger(t), data(300, seed)
	return tenant{dir: dir, l: l, content: content, e: mustEntry(t, dir, l, content, handles)}
}

// holds returns nil if tn's directory holds its unchanged sentinel and, if kept, exactly the entry's file, whose File's
// whole ceiling stays charged, and otherwise no staging file and a wholly unreserved Ledger.
func (tn tenant) holds(ctx context.Context, kept bool) error {
	var want []string
	free := int64(capacity)
	if kept {
		want, free = []string{string(tn.content)}, capacity-ceiling
	}
	got, err := stages(tn.dir)
	if err != nil {
		return err
	}
	if !slices.Equal(got, want) {
		return fmt.Errorf("got staging files %q, want %q", got, want)
	}
	return unreserved(ctx, tn.l, free)
}

// retire evicts tn's entry, whose handles must all be closed, and returns nil if its file is then gone, its Ledger
// wholly unreserved and its sentinel unchanged.
func (tn tenant) retire(ctx context.Context) error {
	if err := tn.e.evict(ctx); err != nil {
		return err
	}
	return tn.holds(ctx, false)
}

// grants acquires handles of e through b until an acquisition is refused or n are held, and returns those handles,
// which the caller must close. When e has room for n handles and b has fewer than n slots, their count is that of b's
// free slots.
func grants(ctx context.Context, b *budget, e *entry, n int) []Handle {
	var hs []Handle
	for range n {
		h, err := b.acquire(ctx, e)
		if err != nil {
			break
		}
		hs = append(hs, h)
	}
	return hs
}

// closeHandles closes every handle of hs once, in order, and returns their failures, joined.
func closeHandles(hs []Handle) error {
	var errs []error
	for _, h := range hs {
		errs = append(errs, h.Close())
	}
	return errors.Join(errs...)
}

// besideHeld runs beside a held operation of a budget handle h whose slot and o's fill b: an acquisition of spare's
// entry, which b must refuse, o's Close, and then acquisitions of spare's entry, of which b must grant exactly one, a
// replacement in o's slot that must read spare's bytes. It returns every handle that it acquired, which the caller must
// close, and its failed observations, joined.
func besideHeld(ctx context.Context, b *budget, o Handle, spare tenant) ([]Handle, error) {
	var errs []error
	kept := grants(ctx, b, spare.e, 4)
	if len(kept) != 0 {
		errs = append(errs, fmt.Errorf("with both slots in use the budget granted %d handles, want none", len(kept)))
	}
	errs = append(errs, o.Close())
	replaced := grants(ctx, b, spare.e, 4)
	kept = append(kept, replaced...)
	if len(replaced) != 1 {
		errs = append(errs, fmt.Errorf("after the other handle's Close the budget granted %d handles, want 1", len(replaced)))
	}
	for _, r := range replaced {
		errs = append(errs, readable(r, spare.content))
	}
	return kept, errors.Join(errs...)
}

// TestBudgetNew checks that newBudget returns a budget of exactly its positive limit of slots, which an entry with room
// for more handles fills through it, and that it refuses a limit that is not positive and a done context with no
// budget.
func TestBudgetNew(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		limit int
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence.
		wantKind      pb.ErrorKind
		wantPermanent bool
	}{
		{
			name:  "Success: a limit of one",
			limit: 1,
		},
		{
			name:  "Success: a limit of three",
			limit: 3,
		},
		{
			name:          "Error: a limit of zero",
			limit:         0,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:          "Error: a negative limit",
			limit:         -1,
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
		},
		{
			name:     "Error: a canceled context",
			limit:    1,
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
		},
		{
			name:     "Error: an expired context",
			limit:    1,
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
		},
	}
	for _, test := range tests {
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		b, err := newBudget(ctx, test.limit)
		if (err != nil) != test.wantErr || (b == nil) != test.wantErr {
			t.Errorf("TestBudgetNew(%s): got a budget == %t, err == %v, wantErr == %t", test.name, b != nil, err, test.wantErr)
		}
		// errors.ToStatus chooses the gRPC code by this kind, and a retry loop stops on a permanent error: a limit that
		// is not positive never becomes valid, while a call with a live context may succeed.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestBudgetNew(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}
		if b == nil {
			continue
		}

		// The budget, not the entry's bound of four, then limits the handles of the entry, which read its bytes.
		tn := newTenant(t, 'n', 4)
		hs := grants(t.Context(), b, tn.e, 4)
		if len(hs) != test.limit {
			t.Errorf("TestBudgetNew(%s): the budget granted %d handles, want %d", test.name, len(hs), test.limit)
		}
		for i, h := range hs {
			if err := readable(h, tn.content); err != nil {
				t.Errorf("TestBudgetNew(%s): handle %d: %v", test.name, i, err)
			}
		}
		if err := closeHandles(hs); err != nil {
			t.Errorf("TestBudgetNew(%s): closing the handles: %v", test.name, err)
		}
		if err := tn.retire(t.Context()); err != nil {
			t.Errorf("TestBudgetNew(%s): retiring the entry: %v", test.name, err)
		}
	}
}

// TestBudgetAcquire checks acquisitions through one budget of three slots over distinct entries, each in its own
// directory and charged to its own Ledger. Handles of different entries share the budget's slots and fill them
// exactly, and each reads its own entry's bytes. A full budget refuses an entry with room of its own with the budget's
// own retryable, warning-level exhaustion and takes no pin of it. A nil entry and a done context are refused before a
// slot is reserved, so even a full budget refuses a nil entry with a permanent invalid-argument error and a canceled
// context with its own error, each at the default error level, rather than with the budget's exhaustion. An entry's
// own refusals, of an entry that already holds its own limit of handles and of an evicted entry, are returned as the
// entry classified them after the slot that their acquisition reserved is released.
// Every refusal leaves exactly the free slots that a later acquisition of another entry takes, and closing every handle
// and evicting every entry then removes every file and credits every charge back.
func TestBudgetAcquire(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// held is the count of handles, each of a distinct entry of one handle, that the test acquires through the
		// budget before the tested acquisition.
		held int
		// target names the tested acquisition's entry: "fresh", a new entry of one handle; "full", the entry of the
		// first held handle; "evicted", a new entry of one handle evicted first; or "nil".
		target string
		// done passes a context that has ended: past its deadline if expired, and otherwise canceled.
		done    bool
		expired bool
		wantErr bool
		// wantKind and wantPermanent are the error's kind and permanence, and wantWarn reports that it carries
		// warning-level log metadata rather than the default error level.
		wantKind      pb.ErrorKind
		wantPermanent bool
		wantWarn      bool
		// wantFree is the count of handles that the budget then grants of another entry with room for four.
		wantFree int
	}{
		{
			name:     "Success: a first handle",
			target:   "fresh",
			wantFree: 2,
		},
		{
			name:     "Success: the last slot, beside handles of two other entries",
			held:     2,
			target:   "fresh",
			wantFree: 0,
		},
		{
			name:     "Error: a budget whose slots hold handles of three other entries",
			held:     3,
			target:   "fresh",
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantWarn: true,
			wantFree: 0,
		},
		{
			name:          "Error: a nil entry against a full budget",
			held:          3,
			target:        "nil",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantFree:      0,
		},
		{
			name:     "Error: a canceled context against a full budget",
			held:     3,
			target:   "fresh",
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
			wantFree: 0,
		},
		{
			name:          "Error: a nil entry",
			held:          1,
			target:        "nil",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantFree:      2,
		},
		{
			name:     "Error: a canceled context",
			held:     1,
			target:   "fresh",
			done:     true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_CANCELED,
			wantFree: 2,
		},
		{
			name:     "Error: an expired context",
			held:     1,
			target:   "fresh",
			done:     true,
			expired:  true,
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED,
			wantFree: 2,
		},
		{
			name:     "Error: an entry that already holds its own limit of handles",
			held:     1,
			target:   "full",
			wantErr:  true,
			wantKind: pb.ErrorKind_ERROR_KIND_RESOURCE_EXHAUSTED,
			wantWarn: true,
			wantFree: 2,
		},
		{
			name:          "Error: an evicted entry",
			held:          1,
			target:        "evicted",
			wantErr:       true,
			wantKind:      pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT,
			wantPermanent: true,
			wantFree:      2,
		},
	}
	for _, test := range tests {
		b, err := newBudget(t.Context(), 3)
		if err != nil {
			t.Fatalf("TestBudgetAcquire(%s): newBudget: %v", test.name, err)
		}
		// hs are the handles that the test acquired, and wants the bytes that each must read.
		var (
			tenants []tenant
			hs      []Handle
			wants   [][]byte
		)
		for i := range test.held {
			tn := newTenant(t, 'a'+byte(i), 1)
			h, err := b.acquire(t.Context(), tn.e)
			if err != nil {
				t.Fatalf("TestBudgetAcquire(%s): acquiring held handle %d: %v", test.name, i, err)
			}
			tenants, hs, wants = append(tenants, tn), append(hs, h), append(wants, tn.content)
		}
		var target tenant
		switch test.target {
		case "fresh", "evicted":
			target = newTenant(t, 't', 1)
			tenants = append(tenants, target)
			if test.target == "evicted" {
				if err := target.e.evict(t.Context()); err != nil {
					t.Errorf("TestBudgetAcquire(%s): evicting the entry first: %v", test.name, err)
				}
			}
		case "full":
			target = tenants[0]
		}
		spare := newTenant(t, 's', 4)
		tenants = append(tenants, spare)
		ctx := t.Context()
		if test.done {
			ctx = ended(ctx, test.expired)
		}

		h, err := b.acquire(ctx, target.e)
		if (err != nil) != test.wantErr || (h == nil) != test.wantErr {
			t.Errorf("TestBudgetAcquire(%s): got a handle == %t, err == %v, wantErr == %t", test.name, h != nil, err, test.wantErr)
		}
		// errors.ToStatus chooses the gRPC code by this kind, and a retry loop stops on a permanent error: a full
		// budget or entry may grant a handle once another closes, while a nil or evicted entry never will.
		kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
		if kind != test.wantKind || permanent != test.wantPermanent {
			t.Errorf("TestBudgetAcquire(%s): got kind %v permanent %t, want %v permanent %t",
				test.name, kind, permanent, test.wantKind, test.wantPermanent)
		}
		// Error.Log logs an error at its LogLevel, so the budget's own exhaustion, like an entry's, must log as a
		// warning, while every other refusal keeps the default error level that it was classified with.
		if test.wantErr {
			want := errors.LevelError
			if test.wantWarn {
				want = errors.LevelWarn
			}
			if first, ok := errors.AsType[errors.Error](err); !ok || first.LogLevel != want {
				t.Errorf("TestBudgetAcquire(%s): got a classified error == %t at log level %v, want one at %v",
					test.name, ok, first.LogLevel, want)
			}
		}
		if h != nil {
			hs, wants = append(hs, h), append(wants, target.content)
		}

		// A refusal released any slot that its acquisition had reserved, so exactly the free slots remain.
		free := grants(t.Context(), b, spare.e, 4)
		if len(free) != test.wantFree {
			t.Errorf("TestBudgetAcquire(%s): the budget then granted %d handles, want %d", test.name, len(free), test.wantFree)
		}
		for range free {
			wants = append(wants, spare.content)
		}
		hs = append(hs, free...)
		for i, o := range hs {
			if err := readable(o, wants[i]); err != nil {
				t.Errorf("TestBudgetAcquire(%s): handle %d: %v", test.name, i, err)
			}
			if o.Size() != int64(len(wants[i])) {
				t.Errorf("TestBudgetAcquire(%s): handle %d got size %d, want %d", test.name, i, o.Size(), len(wants[i]))
			}
		}

		// Only an entry without a pin cleans its file up at eviction, so a refused acquisition that kept a pin would
		// keep its entry's file.
		if err := closeHandles(hs); err != nil {
			t.Errorf("TestBudgetAcquire(%s): closing the handles: %v", test.name, err)
		}
		for i, tn := range tenants {
			if err := tn.retire(t.Context()); err != nil {
				t.Errorf("TestBudgetAcquire(%s): retiring entry %d: %v", test.name, i, err)
			}
		}
	}
}

// TestBudgetClose checks Closes of a handle h of an entry A, acquired through a budget of two slots whose other slot
// holds a handle o of another entry B. Until h's first Close returns, the full budget refuses a third entry C, even
// once h's acquiring context is canceled, and h still reads. That Close frees exactly one slot, which a replacement of
// C takes, and h's retained reader then refuses reads while o still reads. If A is evicted, the Close cleans A's file
// up; if that cleanup is refused, the Close returns the refusal unchanged, and A's file and its whole charge remain
// while the replacement holds the freed slot. A repeated Close then retries the cleanup, which removes the file and
// credits the charge back, and neither it nor a further Close frees the replacement's slot. Once every handle is
// closed, the budget grants both slots again.
func TestBudgetClose(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// cancel cancels h's acquiring context before its Close.
		cancel bool
		// evict evicts A before h's Close, which is then the last Close of A's only handle.
		evict bool
		// refusals is the count of A's cleanups to refuse.
		refusals int
		wantErr  bool
	}{
		{
			name: "Success: a Close of a live entry's handle",
		},
		{
			name:   "Success: a Close after the acquiring context's cancellation",
			cancel: true,
		},
		{
			name:  "Success: the last Close of an evicted entry, which cleans its file up",
			evict: true,
		},
		{
			name:     "Error: a refused cleanup of the last Close, which a repeated Close retries",
			evict:    true,
			refusals: 1,
			wantErr:  true,
		},
	}
	for _, test := range tests {
		b, err := newBudget(t.Context(), 2)
		if err != nil {
			t.Fatalf("TestBudgetClose(%s): newBudget: %v", test.name, err)
		}
		mine, theirs, spare := newTenant(t, 'a', 1), newTenant(t, 'b', 1), newTenant(t, 'c', 4)
		fb := install(mine.e)
		fb.refusals = test.refusals
		ctx, cancel := context.WithCancel(t.Context())
		h, err := b.acquire(ctx, mine.e)
		if err != nil {
			t.Fatalf("TestBudgetClose(%s): acquiring h: %v", test.name, err)
		}
		o, err := b.acquire(t.Context(), theirs.e)
		if err != nil {
			t.Fatalf("TestBudgetClose(%s): acquiring o: %v", test.name, err)
		}
		hs := []Handle{h, o}
		r := h.Reader()
		if test.cancel {
			cancel()
		}

		// Until h's first Close returns, its slot stays in use whatever its acquiring context, and h still reads.
		if extra := grants(t.Context(), b, spare.e, 4); len(extra) != 0 {
			t.Errorf("TestBudgetClose(%s): before the Close the budget granted %d handles, want none", test.name, len(extra))
			hs = append(hs, extra...)
		}
		if err := readable(h, mine.content); err != nil {
			t.Errorf("TestBudgetClose(%s): h before its Close: %v", test.name, err)
		}
		if test.evict {
			if err := mine.e.evict(t.Context()); err != nil {
				t.Errorf("TestBudgetClose(%s): evict: %v", test.name, err)
			}
		}

		err = h.Close()
		cancel()
		if (err != nil) != test.wantErr {
			t.Errorf("TestBudgetClose(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if test.wantErr {
			// The Close returns the refused cleanup unchanged: errors.ToStatus chooses the gRPC code by its kind, a
			// caller may retry it because it is not permanent, and Error.Log logs it at its own warning level. The
			// identity comparison holds only if no error of the budget's wraps the refusal, whose direct cause is busy.
			kind, permanent := errors.Details(err).GetKind(), errors.Is(err, errors.ErrPermanent)
			first, ok := errors.AsType[errors.Error](err)
			if errors.Unwrap(err) != busy || !ok || first.LogLevel != errors.LevelWarn ||
				kind != pb.ErrorKind_ERROR_KIND_TEMPORARY_UNAVAILABLE || permanent {
				t.Errorf("TestBudgetClose(%s): got err == %v (kind %v permanent %t), want the unchanged retryable refusal",
					test.name, err, kind, permanent)
			}
		}
		// The Close closed h's retained reader, which errors.ToStatus sends as a request error and which stops a retry
		// loop by its permanence, even if the cleanup failed, while o reads as before.
		if n, err := r.ReadAt(make([]byte, 1), 0); n != 0 || errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT ||
			!errors.Is(err, errors.ErrPermanent) {
			t.Errorf("TestBudgetClose(%s): a read through h's retained reader read %d: %v, want permanent InvalidArgument",
				test.name, n, err)
		}
		if err := readable(o, theirs.content); err != nil {
			t.Errorf("TestBudgetClose(%s): o after h's Close: %v", test.name, err)
		}
		// Only the cleanup of an evicted entry's last Close removes its file, and a refused cleanup keeps the File's
		// whole ceiling charged.
		if err := mine.holds(t.Context(), !test.evict || test.refusals > 0); err != nil {
			t.Errorf("TestBudgetClose(%s): after h's Close: %v", test.name, err)
		}

		// The Close freed exactly one slot, whether its cleanup succeeded or not.
		replaced := grants(t.Context(), b, spare.e, 4)
		hs = append(hs, replaced...)
		if len(replaced) != 1 {
			t.Errorf("TestBudgetClose(%s): after h's Close the budget granted %d handles, want 1", test.name, len(replaced))
		}
		for i, x := range replaced {
			if err := readable(x, spare.content); err != nil {
				t.Errorf("TestBudgetClose(%s): replacement %d: %v", test.name, i, err)
			}
		}

		// A repeated Close retries a refused cleanup, which removes the file and credits the charge back, and a further
		// Close returns nil; neither frees the replacement's slot.
		for i := range 2 {
			if err := h.Close(); err != nil {
				t.Errorf("TestBudgetClose(%s): repeated Close %d: %v", test.name, i, err)
			}
		}
		if err := mine.holds(t.Context(), !test.evict); err != nil {
			t.Errorf("TestBudgetClose(%s): after the repeated Closes: %v", test.name, err)
		}
		if extra := grants(t.Context(), b, spare.e, 4); len(extra) != 0 {
			t.Errorf("TestBudgetClose(%s): after the repeated Closes the budget granted %d handles, want none", test.name, len(extra))
			hs = append(hs, extra...)
		}

		if err := closeHandles(hs); err != nil {
			t.Errorf("TestBudgetClose(%s): closing the handles: %v", test.name, err)
		}
		// Once every handle is closed, both slots are free: no Close kept one.
		all := grants(t.Context(), b, spare.e, 4)
		if len(all) != 2 {
			t.Errorf("TestBudgetClose(%s): after every Close the budget granted %d handles, want 2", test.name, len(all))
		}
		if err := closeHandles(all); err != nil {
			t.Errorf("TestBudgetClose(%s): closing the last handles: %v", test.name, err)
		}
		for _, tn := range []tenant{mine, theirs, spare} {
			if err := tn.retire(t.Context()); err != nil {
				t.Errorf("TestBudgetClose(%s): retiring an entry: %v", test.name, err)
			}
		}
		if fb.closes != 1 || fb.attempts != 1+test.refusals {
			t.Errorf("TestBudgetClose(%s): got %d cleanups through to A's File of %d attempts, want 1 of %d",
				test.name, fb.closes, fb.attempts, 1+test.refusals)
		}
	}
}

// TestBudgetConcurrent checks two schedules over a handle h, acquired through a budget of two slots, of an evicted
// entry A of which h is the only handle, joined through a Default-pool Group. Each holds one operation of h at A's
// file: a read through h's retained reader, or the cleanup of h's first Close, before which that Close has released
// h's pin. While it is held, no Close of h can have returned, A's file and its whole charge remain and h's slot stays
// in use: with a handle o of another entry B in the other slot, an acquisition of a third entry C is refused, and once
// o's Close, which waits for nothing of h's, frees its slot, exactly one replacement of C is granted, reads and stays
// open. Two Closes of h and a read through its retained reader are launched meanwhile. After the release and the join,
// the read reports every byte if it was the held operation and is otherwise refused as a closed handle's read, both
// Closes return nil, exactly one cleanup has removed A's file and credited its charge back, and the budget grants
// exactly one more handle beside the replacement, so neither Close kept h's slot or released it twice. It does not
// show that a launched operation reached a lock before the held one was released, only that its outcome is that of
// running after it.
func TestBudgetConcurrent(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name string
		// ops are the operations to launch, the first held at its gate: "read" through h's retained reader, "close" of
		// h, or "other", which runs besideHeld.
		ops      []string
		wantErrs []bool
	}{
		{
			name:     "Success: two Closes behind a held read",
			ops:      []string{"read", "close", "close", "other"},
			wantErrs: []bool{false, false, false, false},
		},
		{
			name:     "Error: a read and a second Close behind a held cleanup of the first Close",
			ops:      []string{"close", "read", "close", "other"},
			wantErrs: []bool{false, true, false, false},
		},
	}
	for _, test := range tests {
		b, err := newBudget(t.Context(), 2)
		if err != nil {
			t.Fatalf("TestBudgetConcurrent(%s): newBudget: %v", test.name, err)
		}
		mine, theirs, spare := newTenant(t, 'a', 1), newTenant(t, 'b', 1), newTenant(t, 'c', 4)
		fb := install(mine.e)
		h, err := b.acquire(t.Context(), mine.e)
		if err != nil {
			t.Fatalf("TestBudgetConcurrent(%s): acquiring h: %v", test.name, err)
		}
		o, err := b.acquire(t.Context(), theirs.e)
		if err != nil {
			t.Fatalf("TestBudgetConcurrent(%s): acquiring o: %v", test.name, err)
		}
		r := h.Reader()
		// h holds A's only pin, so its first Close is the last and cleans A's file up.
		if err := mine.e.evict(t.Context()); err != nil {
			t.Fatalf("TestBudgetConcurrent(%s): evict: %v", test.name, err)
		}
		entered, proceed, finished := make(chan struct{}, 1), make(chan struct{}), make(chan struct{}, 1)
		fb.gate, fb.entered, fb.proceed = test.ops[0], entered, proceed
		errs := make([]error, len(test.ops))
		p := make([]byte, len(mine.content))
		n := 0
		var kept []Handle

		// From the first launch until proceed is closed and Wait returns, nothing may stop the test: a held operation
		// would never finish.
		g := context.Pool(t.Context()).Default().Group()
		for i, op := range test.ops {
			g.Go(t.Context(), func(ctx context.Context) error {
				switch op {
				case "read":
					n, errs[i] = r.ReadAt(p, 0)
				case "close":
					errs[i] = h.Close()
				case "other":
					kept, errs[i] = besideHeld(ctx, b, o, spare)
					finished <- struct{}{}
				}
				return nil
			})
			if i > 0 {
				continue
			}
			wait, cancel := context.WithTimeout(t.Context(), time.Minute)
			_, res := chans.Get(wait, entered)
			cancel()
			if !res.OK() {
				t.Errorf("TestBudgetConcurrent(%s): the %s never reached the file: %v", test.name, op, res)
				continue
			}
			// While the operation is held, the evicted entry keeps its file and the File's whole ceiling.
			if err := mine.holds(t.Context(), true); err != nil {
				t.Errorf("TestBudgetConcurrent(%s): during the held %s: %v", test.name, op, err)
			}
		}
		wait, cancel := context.WithTimeout(t.Context(), time.Minute)
		if _, res := chans.Get(wait, finished); !res.OK() {
			t.Errorf("TestBudgetConcurrent(%s): the acquisitions beside the held %s did not finish: %v", test.name, test.ops[0], res)
		}
		cancel()
		close(proceed)
		if err := g.Wait(t.Context()); err != nil {
			t.Errorf("TestBudgetConcurrent(%s): %v", test.name, err)
		}

		for i, op := range test.ops {
			if (errs[i] != nil) != test.wantErrs[i] {
				t.Errorf("TestBudgetConcurrent(%s): %s got err == %v, wantErr == %t", test.name, op, errs[i], test.wantErrs[i])
			}
		}
		read := slices.Index(test.ops, "read")
		if test.wantErrs[read] {
			// A read after its handle's Close is refused with a permanent InvalidArgument, which errors.ToStatus sends
			// as a request error and which stops a retry loop.
			err := errs[read]
			if errors.Details(err).GetKind() != pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT || !errors.Is(err, errors.ErrPermanent) {
				t.Errorf("TestBudgetConcurrent(%s): got read err == %v, want permanent InvalidArgument", test.name, err)
			}
		} else if n != len(mine.content) || !bytes.Equal(p, mine.content) {
			t.Errorf("TestBudgetConcurrent(%s): the held read got %d bytes %q, want %q", test.name, n, p, mine.content)
		}
		if fb.closes != 1 || fb.attempts != 1 {
			t.Errorf("TestBudgetConcurrent(%s): got %d cleanups through to A's File of %d attempts, want 1 of 1",
				test.name, fb.closes, fb.attempts)
		}
		if err := mine.holds(t.Context(), false); err != nil {
			t.Errorf("TestBudgetConcurrent(%s): after the join: %v", test.name, err)
		}
		// h's slot was released exactly once: beside the replacement, the budget grants one more handle, and a second
		// release would have freed the replacement's slot too.
		after := grants(t.Context(), b, spare.e, 4)
		if len(after) != 1 {
			t.Errorf("TestBudgetConcurrent(%s): after the join the budget granted %d handles, want 1", test.name, len(after))
		}

		if err := closeHandles(slices.Concat([]Handle{h, o}, kept, after)); err != nil {
			t.Errorf("TestBudgetConcurrent(%s): closing the handles: %v", test.name, err)
		}
		for _, tn := range []tenant{mine, theirs, spare} {
			if err := tn.retire(t.Context()); err != nil {
				t.Errorf("TestBudgetConcurrent(%s): retiring an entry: %v", test.name, err)
			}
		}
	}
}
