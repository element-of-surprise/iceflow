package integrity

import (
	"testing"
	"time"

	pb "github.com/element-of-surprise/iceflow/proto"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestDeleteReplacements distinguishes an absent analysis from a genuine no-match and preserves cancellation
// precedence even without an observation or usable scope.
func TestDeleteReplacements(t *testing.T) {
	t.Parallel()
	s := catalog.Scope{Account: "fixture", Container: "warehouse"}
	stopped, cancel := context.WithCancel(t.Context())
	cancel()
	expired, end := context.WithDeadline(t.Context(), time.Unix(1, 0))
	defer end()
	for _, test := range []struct {
		name string
		ctx  context.Context
		p    *DeletePreview
		kind pb.ErrorKind
	}{
		{"Error: no preview", t.Context(), nil, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: zero preview", t.Context(), &DeletePreview{}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: fabricated public observation", t.Context(), &DeletePreview{Observation: &DeleteObservation{}}, pb.ErrorKind_ERROR_KIND_INVALID_ARGUMENT},
		{"Error: canceled before comparison", stopped, nil, pb.ErrorKind_ERROR_KIND_CANCELED},
		{"Error: deadline before comparison", expired, nil, pb.ErrorKind_ERROR_KIND_DEADLINE_EXCEEDED},
	} {
		if err := test.p.CheckReplacements(test.ctx, s, nil); errors.Details(err).GetKind() != test.kind {
			t.Fatalf("%s: wrong comparison refusal: %v", test.name, err)
		}
	}
}
