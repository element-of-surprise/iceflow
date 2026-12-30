package catalog

import (
	"testing"

	"github.com/element-of-surprise/iceflow/proto/dispatch"
	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/errors"
	"github.com/element-of-surprise/iceflow/service/model"
	"google.golang.org/protobuf/proto"
)

// TestCursorSettlementVersion pairs exact target bytes with synthetic reused registry versions. A pending
// renewal or release must not be confirmed or credited locally or on a cold pass at a known predecessor.
func TestCursorSettlementVersion(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		release bool
		tag     blob.ETag
		wantErr bool
	}{
		{"Success: exact renewal at fresh version", false, `"fresh"`, false},
		{"Error: renewal at insertion predecessor", false, `"c0"`, true},
		{"Error: renewal at earlier renewal predecessor", false, `"c1"`, true},
		{"Error: renewal at its own predecessor", false, `"c2"`, true},
		{"Success: exact release at fresh version", true, `"fresh"`, false},
		{"Error: release at insertion predecessor", true, `"c0"`, true},
		{"Error: release at earlier renewal predecessor", true, `"c1"`, true},
		{"Error: release at its own predecessor", true, `"c3"`, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		cfg := hpConfig{kind: model.KindDrainMember, mode: storage.ExecutionMode_EXECUTION_MODE_PUBLICATION, revision: 8}
		f := newHEFixture(t, ctx, cfg, heSucc{kind: cfg.kind, mode: cfg.mode})
		f.root.Allocations = nil
		m, base := f.manifest(t, ctx, hpStandalone, true)
		f.addRoots(m)
		cur := f.cursor(t, ctx, hpReader(m, base, nil), 2)
		if !test.release {
			cur.Release = nil
		}
		_, data, observed := cursorTarget(cur)
		*observed = false
		f.root.Cursors = []*dispatch.CursorLease{cur}
		f.registry = data
		s, p := newHEPool(t, ctx, f)
		loc := newLayout(hpScope).location(lifetimesName)
		o := s.objects[loc]
		o.tag = test.tag
		s.objects[loc] = o
		local := proto.CloneOf(f.root)
		err := confirmRegistry(ctx, local, test.tag, data)
		_, _, seen := cursorTarget(local.Cursors[0])
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypeTemporaryUnavailable || *seen == test.wantErr {
			t.Errorf("%s: local observation %t, error %v", test.name, *seen, err)
		}
		rootTag := s.objects[p.root].tag
		free, ops, pending := heBalance(t, ctx, p)
		d := &identityDomain{pool: p}
		err = d.recover(ctx)
		after, tag, _, loadErr := p.load(ctx)
		if loadErr != nil {
			t.Fatal(loadErr)
		}
		_, _, seen = cursorTarget(after.Cursors[0])
		af, ao, ap := heBalance(t, ctx, p)
		writes := 1
		if test.wantErr {
			writes = 0
		} else if test.release {
			free += cur.Release.PriorSize - int64(len(cur.Release.Body))
			ops++
			pending += cursorReleaseLimit
		}
		if (err != nil) != test.wantErr || err != nil && kindOf(err) != errors.TypeTemporaryUnavailable || d.ready == test.wantErr || *seen == test.wantErr ||
			(tag == rootTag) != test.wantErr || af != free || ao != ops || ap != pending || s.rootPuts != writes || s.targetPuts != 0 {
			t.Errorf("%s: cold observation %t, ready %t, error %v", test.name, *seen, d.ready, err)
		}
		if !test.wantErr {
			o.tag = blob.ETag(cur.IfMatch)
			s.objects[loc] = o
			if err := confirmRegistry(ctx, local, o.tag, nil); err != nil {
				t.Errorf("%s: revalidated historical cursor: %v", test.name, err)
			}
			if err := (&identityDomain{pool: p}).recover(ctx); err != nil || s.rootPuts != writes || s.objects[p.root].tag != tag {
				t.Errorf("%s: historical confirmation was not preserved: %v", test.name, err)
			}
		}
	}
}
