package catalog

import (
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestRootConfirmationRoom presents otherwise valid pending records to the real pool loader. The smaller
// strong ETag fits exactly when observed; one additional byte cannot be funded by the encoding envelope.
func TestRootConfirmationRoom(t *testing.T) {
	t.Parallel()
	for _, kind := range []string{"terminal", "read admission", "cursor release", "clear"} {
		tests := []struct {
			name    string
			extra   int
			wantErr bool
		}{
			{"Success: confirmed form fits exactly", 0, false},
			{"Error: only the pending form fits", 1, true},
		}
		for _, test := range tests {
			ctx := t.Context()
			c := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION}
			if kind == "read admission" {
				c = hpConfig{kind: model.KindExecute, mode: storage.ExecutionMode_EXECUTION_MODE_READ_ONLY}
			}
			f := newHPFixture(t, ctx, c)
			var msg proto.Message
			var tag *string
			var observed *bool
			var limit int
			switch kind {
			case "terminal":
				n := f.attempt.Terminal
				msg, tag, observed, limit = n, &n.IfMatch, &n.Observed, failureLimit
			case "clear":
				n := f.clear(true)
				f.attempt.Reservation.Clear = n
				msg, tag, observed, limit = n, &n.IfMatch, &n.Observed, clearLimit
			case "read admission":
				f.attempt.Reservation, f.attempt.Terminal = nil, nil
				m, base := f.manifest(t, ctx, hpRead, true)
				v := f.intent(t, ctx, m, base, hpID(), hpID(), true)
				f.addRoots(m)
				g := hpReader(m, base, v)
				f.root.Cursors = []*dispatch.CursorLease{f.cursor(t, ctx, g, 0)}
				f.admit(t, ctx, g, v, true)
				n := f.attempt.ReadAdmission
				msg, tag, observed, limit = n, &n.IfMatch, &n.Observed, failureLimit/2
			case "cursor release":
				m, base := f.manifest(t, ctx, hpStandalone, true)
				f.addRoots(m)
				cursor := f.cursor(t, ctx, hpReader(m, base, nil), 0)
				f.root.Cursors = []*dispatch.CursorLease{cursor}
				n := cursor.Release
				msg, tag, observed, limit = n, &n.IfMatch, &n.Observed, cursorReleaseLimit
			}
			// Expand a valid condition, measuring after each change because its length prefix can grow too.
			*tag = `"` + strings.Repeat("x", limit/2) + `"`
			for range 2 {
				n := len(*tag) - 2 + limit + test.extra - proto.Size(msg)
				if n < 128 || n > limit {
					t.Fatalf("%s: ETag padding out of range: %d", kind, n)
				}
				*tag = `"` + strings.Repeat("x", n) + `"`
			}
			if proto.Size(msg) != limit+test.extra || !*observed {
				t.Fatalf("%s: wrong confirmed fixture size or phase", kind)
			}
			*observed = false
			s := &hpStore{objects: map[string]hpObject{}}
			p, err := canonicalPool(ctx, func() blob.Store { return s }, hpScope, hpCapacity)
			if err != nil {
				t.Fatal(err)
			}
			f.install(t, s, p)
			_, _, _, err = p.load(ctx)
			if (err != nil) != test.wantErr || (test.wantErr &&
				(kindOf(err) != errors.TypeCorruptMetadata || !errors.Details(err).GetPermanent())) || s.reads != 1 || s.other != 0 {
				t.Errorf("%s (%s): root load %v, GETs %d, other calls %d", test.name, kind, err, s.reads, s.other)
			}
		}
	}
}
