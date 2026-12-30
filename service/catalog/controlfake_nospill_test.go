package catalog_test

// Required growth spends only its own backing, an attempt's completion envelope or an anchor's pool, as
// runtime-boundary-v1's completion_budget locks it. The envelope is remaining retained growth of the mutable status, not
// a per-write payload debit: a same-size rewrite spends nothing. When the backing is spent, a required write is
// refused even though a fresh observation leaves new-growth room, so nothing spills into new growth and no fallback is
// terminal headroom. The provider checks no record format, so long opaque ETags and large opaque payloads are
// forwarded; whether the catalog preserves a typed error detail is a native catalog test, not one of these.

import (
	"reflect"
	"strings"
	"testing"

	"github.com/gostdlib/base/values/sizes"

	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

func TestCHFakeNoSpill(t *testing.T) {
	t.Parallel()

	// budget stands in for int64(maxRecordBytes); the rows scale with it, so a small value keeps them cheap.
	const budget = 4 * sizes.KiB
	type scope struct {
		e         chEnv
		c         *chClient
		a         chAttempt
		lifetimes blob.ETag
	}
	// setup observes a 50-byte identity, a 60-byte status and a 40-byte lifetimes record, then begins attempt 1 with
	// an 80-byte status CAS carrying the budget. The lifetimes pool is 100 bytes; capacity leaves ample new growth.
	setup := func(t *testing.T) *scope {
		e := newCHEnv(t, chTight(100000))
		s := &scope{e: e, a: e.seedTx(), lifetimes: e.fb.seed(chLifetimes, chBytes(40, 'm'))}
		s.c = e.attach(t)
		e.refresh(t, s.c)
		e.start(t, s.c, &s.a, budget)
		return s
	}
	status := func(s *scope, n int) catalog.ControlWrite {
		return chW(s.a.work, catalog.ControlRequired, nil, s.e.replace(chTxRel(s.a.tx, "status.pb"), chBytes(n, 't'), s.a.status))
	}
	lifetimes := func(s *scope, n int) catalog.ControlWrite {
		return chW(catalog.ControlWork{}, catalog.ControlRequired, nil, s.e.replace(chLifetimes, chBytes(n, 'm'), s.lifetimes))
	}
	longETag := blob.ETag(`"` + strings.Repeat("e", 298) + `"`)

	tests := []struct {
		name string
		// marks are the sizes of required status rewrites made first, such as RESOLVING marks and their retries.
		marks []int
		last  func(s *scope) catalog.ControlWrite
		// growth is the last write's envelope, which the fresh observation's new-growth room must exceed.
		growth int64
		// sends is the Puts the last write makes: a refusal sends none.
		sends    int
		wantErr  bool
		wantType errors.Type
	}{
		{
			name:   "Success: a terminal status that spends exactly the attempt's remaining envelope",
			last:   func(s *scope) catalog.ControlWrite { return status(s, 80+budget) },
			growth: budget, sends: 1,
		},
		{
			name:   "Success: a RESOLVING mark, then a terminal status that spends the rest of the envelope",
			marks:  []int{80 + budget/2},
			last:   func(s *scope) catalog.ControlWrite { return status(s, 80+budget) },
			growth: budget / 2, sends: 1,
		},
		{
			name:   "Success: repeated same-size status rewrites spend nothing of the envelope",
			marks:  []int{80 + budget/2, 80 + budget/2, 80 + budget/2, 80 + budget/2, 80 + budget/2, 80 + budget/2, 80 + budget/2},
			last:   func(s *scope) catalog.ControlWrite { return status(s, 80+budget) },
			growth: budget / 2, sends: 1,
		},
		{
			name:   "Success: a 3 KiB opaque status payload within the envelope is forwarded, as no record format is checked",
			last:   func(s *scope) catalog.ControlWrite { return status(s, 80+3*sizes.KiB) },
			growth: 3 * sizes.KiB, sends: 1,
		},
		{
			name: "Error: a required replace conditioned on a 298-byte opaque ETag is forwarded, not refused by format",
			last: func(s *scope) catalog.ControlWrite {
				return chW(s.a.work, catalog.ControlRequired, nil, s.e.replace(chTxRel(s.a.tx, "status.pb"), chBytes(100, 't'), longETag))
			},
			growth: 100, sends: 1,
			wantErr: true, wantType: errors.TypeUnknown,
		},
		{
			name:    "Error: a terminal status one byte beyond the attempt's remaining envelope",
			last:    func(s *scope) catalog.ControlWrite { return status(s, 80+budget+1) },
			growth:  budget + 1,
			wantErr: true, wantType: errors.TypeResourceExhausted,
		},
		{
			name:    "Error: a terminal status one byte beyond what a RESOLVING mark left of the envelope",
			marks:   []int{80 + budget/2},
			last:    func(s *scope) catalog.ControlWrite { return status(s, 80+budget+1) },
			growth:  budget/2 + 1,
			wantErr: true, wantType: errors.TypeResourceExhausted,
		},
		{
			name:    "Error: a lifetimes replace one byte beyond its anchor's pool",
			last:    func(s *scope) catalog.ControlWrite { return lifetimes(s, 141) },
			growth:  101,
			wantErr: true, wantType: errors.TypeResourceExhausted,
		},
	}

	for _, test := range tests {
		s := setup(t)
		marked := true
		for i, n := range test.marks {
			res, err := s.c.Write(t.Context(), status(s, n))
			if err != nil {
				t.Errorf("TestCHFakeNoSpill(%s): status rewrite %d of %d bytes: %v", test.name, i, n, err)
				marked = false
				break
			}
			s.a.status = res.ETag
		}
		if !marked {
			continue
		}
		// Each rewrite spends only its growth over the version it replaced.
		var grown int64
		for i, prev := range append([]int{80}, test.marks...)[:len(test.marks)] {
			grown += int64(max(0, test.marks[i]-prev))
		}
		rec, _ := s.e.d.work(s.a.work)
		if left := int64(budget) - grown; rec.Remaining != left {
			t.Errorf("TestCHFakeNoSpill(%s): status rewrites left %d of the envelope, want %d", test.name, rec.Remaining, left)
			continue
		}
		left := rec.Remaining
		before, puts := s.e.d.state(), s.e.puts("")
		committed := before.Cut.Observed + before.Settled - before.Cut.Mark + before.Debt + before.Reserved
		if room := s.e.d.policy.Capacity - committed; room <= test.growth || before.Cut.Seq == 0 {
			t.Fatalf("TestCHFakeNoSpill(%s): setup left %d bytes of new-growth room on observation %d, want more than %d on a fresh one",
				test.name, room, before.Cut.Seq, test.growth)
		}
		w := test.last(s)
		_, err := s.c.Write(t.Context(), w)
		if msg := chCheckErr(err, test.wantErr, test.wantType, chAnyPerm); msg != "" {
			t.Errorf("TestCHFakeNoSpill(%s): %s", test.name, msg)
			continue
		}
		if n := s.e.puts("") - puts; n != test.sends {
			t.Errorf("TestCHFakeNoSpill(%s): the write sent %d Puts, want %d", test.name, n, test.sends)
		}
		if msg := chCheckBound(s.e.d); msg != "" {
			t.Errorf("TestCHFakeNoSpill(%s): %s", test.name, msg)
		}
		op, recorded := s.e.d.op(w.ID)
		if test.sends == 0 {
			if recorded {
				t.Errorf("TestCHFakeNoSpill(%s): the refused write was recorded", test.name)
			}
			if after := s.e.d.state(); !reflect.DeepEqual(after, before) {
				t.Errorf("TestCHFakeNoSpill(%s): the refusal changed the accounting from %+v to %+v", test.name, before, after)
			}
			continue
		}
		if !recorded || op.IfMatch != w.Put.IfMatch || op.Envelope != test.growth {
			t.Errorf("TestCHFakeNoSpill(%s): got operation %v conditioned on %d ETag bytes with envelope %d, want it recorded on %d bytes with %d",
				test.name, recorded, len(op.IfMatch), op.Envelope, len(w.Put.IfMatch), test.growth)
		}
		if after, _ := s.e.d.work(s.a.work); left-after.Remaining != test.growth || before.Reserved-s.e.d.state().Reserved != test.growth {
			t.Errorf("TestCHFakeNoSpill(%s): the write spent %d of the envelope and %d reserved bytes, want its growth %d",
				test.name, left-after.Remaining, before.Reserved-s.e.d.state().Reserved, test.growth)
		}
	}
}

func TestCHFakeAttemptEnvelopes(t *testing.T) {
	t.Parallel()

	// envelope is int64(maxRecordBytes), every attempt's completion envelope. Only accounting uses it: no write is
	// larger than 80 bytes.
	const envelope = 64 * sizes.MiB
	tests := []struct {
		name     string
		capacity int64
		// attempts are begun in order; the last is refused when wantErr.
		attempts int
		wantErr  bool
	}{
		{
			name:     "Success: a 256 MiB scope funds three attempt envelopes beside its four 1 MiB anchor pools",
			capacity: 256 * sizes.MiB, attempts: 3,
		},
		{
			name:     "Error: a fourth attempt in a 256 MiB scope is refused before its status CAS while three unfinished attempts hold their envelopes",
			capacity: 256 * sizes.MiB, attempts: 4, wantErr: true,
		},
		{
			name:     "Error: a scope that cannot fund one envelope beside its anchor pools refuses the first attempt",
			capacity: envelope, attempts: 1, wantErr: true,
		},
	}

	for _, test := range tests {
		e := newCHEnv(t, func(p *chPolicy) { p.Capacity = test.capacity })
		as := make([]chAttempt, test.attempts)
		for i := range as {
			as[i] = e.seedTx()
		}
		c := e.attach(t)
		e.refresh(t, c)
		last := len(as) - 1
		for i := range as[:last] {
			e.start(t, c, &as[i], envelope)
		}
		a := as[last]
		before, puts := e.d.state(), e.puts("")
		w := chW(a.work, catalog.ControlNewGrowth, chBegin(envelope), e.replace(chTxRel(a.tx, "status.pb"), chBytes(80, 'a'), a.status))
		_, err := c.Write(t.Context(), w)
		if msg := chCheckErr(err, test.wantErr, errors.TypeResourceExhausted, chRetryable); msg != "" {
			t.Errorf("TestCHFakeAttemptEnvelopes(%s): %s", test.name, msg)
			continue
		}
		if msg := chCheckBound(e.d); msg != "" {
			t.Errorf("TestCHFakeAttemptEnvelopes(%s): %s", test.name, msg)
		}
		if !test.wantErr {
			if rec, ok := e.d.work(a.work); !ok || rec.Remaining != envelope {
				t.Errorf("TestCHFakeAttemptEnvelopes(%s): the attempt enrolled %v with %d of its envelope, want %d", test.name, ok, rec.Remaining, int64(envelope))
			}
			continue
		}
		if n := e.puts("") - puts; n != 0 {
			t.Errorf("TestCHFakeAttemptEnvelopes(%s): the refused allocation sent %d Puts, want none", test.name, n)
		}
		if got := e.etag(t, chTxRel(a.tx, "status.pb")); got != a.status {
			t.Errorf("TestCHFakeAttemptEnvelopes(%s): the refused allocation changed status from %s to %s", test.name, a.status, got)
		}
		if _, ok := e.d.work(a.work); ok {
			t.Errorf("TestCHFakeAttemptEnvelopes(%s): the refused allocation enrolled its attempt", test.name)
		}
		if after := e.d.state(); !reflect.DeepEqual(after, before) {
			t.Errorf("TestCHFakeAttemptEnvelopes(%s): the refusal changed the accounting from %+v to %+v", test.name, before, after)
		}
	}
}
