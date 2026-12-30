//go:build iceflow_local_demo

package blob

import (
	"crypto/sha256"
	"fmt"
	"io"
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// localStageBody calls a fixture's next put while the current put still owns its staging slot.
type localStageBody func() error

// ReadContext ends the empty fixture body or supplies its scripted error.
func (b localStageBody) ReadContext(context.Context, []byte) (int, error) { return 0, b() }

// TestLocalStaging fills one namespace from independent clients, without scheduling or sleeping: each reader
// enters the next put before returning. Every pass must restore all slots, including after a successful commit.
func TestLocalStaging(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	ns, err := NewLocal(ctx, "warehouse", "demo")
	if err != nil {
		t.Fatal(err)
	}
	other, err := NewLocal(ctx, "warehouse", "demo")
	if err != nil {
		t.Fatal(err)
	}
	empty := sha256.Sum256(nil)
	tests := []struct {
		name, prefix                         string
		bodyErr, stale, cancelAtEOF, wantErr bool
	}{
		{name: "Error: bad body releases its slot", prefix: "bad", bodyErr: true, wantErr: true},
		{name: "Error: condition refusal releases its slot", prefix: "stale", stale: true, wantErr: true},
		{name: "Error: canceled commit releases its slot", prefix: "canceled", cancelAtEOF: true, wantErr: true},
		{name: "Success: all eight slots are reusable", prefix: "success"},
	}
	for _, test := range tests {
		var enter func(int)
		enter = func(depth int) {
			t.Helper()
			reads := 0
			callCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			args := PutArgs{Location: fmt.Sprintf("%s/%d", test.prefix, depth), IfNoneMatch: true, SHA256: empty}
			if test.stale {
				args.IfMatch, args.IfNoneMatch = `"absent"`, false
			}
			bodyErr := errors.New("fixture body failure")
			args.Body = localStageBody(func() error {
				reads++
				if depth >= 8 || reads > 1 {
					t.Fatalf("%s: unexpected body read at depth %d", test.name, depth)
				}
				enter(depth + 1)
				if test.bodyErr {
					return bodyErr
				}
				if test.cancelAtEOF {
					cancel()
				}
				return io.EOF
			})
			result, err := ns.Client().Put(callCtx, args)
			if depth == 8 {
				// Catalog callers must distinguish definitely unsent capacity pressure from a dispatched conflict.
				if reads != 0 || result != (WriteResult{}) || errors.Type(errors.Details(err).GetKind()) != errors.TypeResourceExhausted ||
					errors.Is(err, errors.ErrPermanent) {
					t.Fatalf("%s: ninth put read %d times or was not refused unsent: %+v, %v", test.name, reads, result, err)
				}
				invalid := args
				invalid.Size = -1
				if res, err := ns.Client().Put(ctx, invalid); res != (WriteResult{}) || reads != 0 ||
					errors.Type(errors.Details(err).GetKind()) != errors.TypeInvalidArgument {
					t.Fatalf("%s: pressure masked invalid request: %+v, %v", test.name, res, err)
				}
				if _, err := ns.Reader().Get(ctx, args.Location); !MissingObject(err) {
					t.Fatalf("%s: refused put created the target: %v", test.name, err)
				}
				// The same container and prefix in another volatile namespace consume no slots here.
				args.IfMatch, args.IfNoneMatch, args.Body = "", true, localStageBody(func() error { return io.EOF })
				if _, err := other.Client().Put(ctx, args); err != nil {
					t.Fatalf("%s: different namespace: %v", test.name, err)
				}
				return
			}
			if reads != 1 || (err != nil) != test.wantErr || test.bodyErr && !errors.Is(err, bodyErr) ||
				test.stale && errors.Type(errors.Details(err).GetKind()) != errors.TypePreconditionFailed ||
				test.cancelAtEOF && !errors.Is(err, context.Canceled) || !test.wantErr && !result.ETag.Valid() {
				t.Fatalf("%s: depth %d read %d times: %+v, %v", test.name, depth, reads, result, err)
			}
		}
		enter(0)
		if got := ns.state.puts.Len(); got != 0 {
			t.Fatalf("%s: %d staging slots remain held", test.name, got)
		}
	}
}
