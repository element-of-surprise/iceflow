package catalog_test

import (
	"testing"
	"time"

	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
)

// TestOutcomeResolution checks the resolver Commit reuses for its own attempt n: it resolves exactly attempt n, as
// ResolveTransaction would, and an attempt the status does not hold is corrupt rather than another attempt's outcome.
func TestOutcomeResolution(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name  string
		plant func(w *ocWriter)
		// n returns the attempt resolved.
		n        func(w *ocWriter) model.AttemptID
		want     func(w *ocWriter) model.TransactionResult
		wantErr  bool
		wantType errors.Type
		perm     rcPermanence
	}{
		{
			name: "Success: an acknowledged attempt n is verified from its retained proof",
			plant: func(w *ocWriter) {
				w.prepared()
				w.committed(w.publish(), w.e.fb.clock.Now().Add(time.Hour), nil)
			},
			n:    func(w *ocWriter) model.AttemptID { return w.n },
			want: (*ocWriter).committedResult,
		},
		{
			name: "Success: a nonterminal attempt n already on the ancestry is committed",
			plant: func(w *ocWriter) {
				w.prepared()
				w.publish()
			},
			n:    func(w *ocWriter) model.AttemptID { return w.n },
			want: (*ocWriter).committedResult,
		},
		{
			name:     "Error: an attempt the status does not hold is corrupt",
			plant:    (*ocWriter).prepared,
			n:        func(w *ocWriter) model.AttemptID { return w.n + 1 },
			want:     func(*ocWriter) model.TransactionResult { return model.TransactionResult{} },
			wantErr:  true,
			wantType: errors.TypeCorruptMetadata,
			perm:     rcPermanent,
		},
	}

	for _, test := range tests {
		w := ocAdmit(t)
		test.plant(w)
		mark, planted := len(w.e.fb.events()), chActual(w.e.fb)-w.admitted

		got, err := w.p.s.OCResolution(t.Context(), w.tx, test.n(w))
		if msg := rcCheckErr(err, test.wantErr, test.wantType, test.perm); msg != "" {
			t.Errorf("TestOutcomeResolution(%s): %s", test.name, msg)
			continue
		}
		if want := test.want(w); got != want {
			t.Errorf("TestOutcomeResolution(%s): got %+v, want %+v", test.name, got, want)
		}
		j := ocSince(w.e, mark)
		if n, m := j.count(fakePut, nil), j.count(fakeAcquire, nil); n != 0 || m != 0 {
			t.Errorf("TestOutcomeResolution(%s): sent %d puts and %d acquisitions, want none", test.name, n, m)
		}
		for _, msg := range ocAudit(w, j, planted) {
			t.Errorf("TestOutcomeResolution(%s): %s", test.name, msg)
		}
	}
}
