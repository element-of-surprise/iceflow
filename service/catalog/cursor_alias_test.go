package catalog_test

import (
	"crypto/sha256"
	"slices"
	"strings"
	"testing"

	"github.com/element-of-surprise/iceflow/proto/storage"
	"github.com/element-of-surprise/iceflow/service/blob"
	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
	"google.golang.org/protobuf/proto"
)

// cursorAlias substitutes another live incarnation's registration ID in a standalone cursor insertion.
type cursorAlias struct {
	catalog.ControlClient
	registry, id, incumbent string
	edited                  bool
}

// Write forwards all other operations unchanged. The substitution preserves the exact original registry row.
func (c *cursorAlias) Write(ctx context.Context, w catalog.ControlWrite) (blob.WriteResult, error) {
	if c.id != "" && w.Put.Location == c.registry && w.Use == catalog.ControlNewGrowth {
		b, err := fakeReadBody(ctx, w.Put)
		if err != nil {
			return blob.WriteResult{}, err
		}
		var rec storage.LifetimesRecord
		if err := proto.Unmarshal(b, &rec); err != nil {
			return blob.WriteResult{}, err
		}
		for _, g := range rec.Registrations {
			if g.Incarnation != c.incumbent {
				g.Id = c.id
				c.edited = true
			}
		}
		slices.SortFunc(rec.Registrations, func(a, b *storage.Registration) int {
			if n := strings.Compare(a.Id, b.Id); n != 0 {
				return n
			}
			return strings.Compare(a.Incarnation, b.Incarnation)
		})
		b, err = (proto.MarshalOptions{Deterministic: true}).Marshal(&rec)
		if err != nil {
			return blob.WriteResult{}, err
		}
		w.Put.Body, w.Put.Size, w.Put.SHA256 = &chBody{data: b}, int64(len(b)), sha256.Sum256(b)
	}
	return c.ControlClient.Write(ctx, w)
}

// TestCursorRegistryAlias checks the current registry independently of the limited provider's cursor inventory.
// The fixture starts with an existing cursor opened by a different Store, then exercises the new Store's Pin.
func TestCursorRegistryAlias(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		wantErr bool
		braced  bool
	}{
		{"Success: another incarnation adds a distinct cursor", false, false},
		{"Error: another incarnation proposes the same cursor ID", true, false},
		{"Error: braced spelling of another incarnation's ID is not a new identity", true, true},
	}
	for _, test := range tests {
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		old := e.open()
		existing, err := old.s.Pin(ctx, e.cursor(1))
		if err != nil {
			t.Fatal(err)
		}
		c := &cursorAlias{registry: e.fb.location(crRegistry), incumbent: existing.Registration.Incarnation}
		if test.wantErr {
			c.id = existing.Registration.ID.String()
		}
		kind := errors.TypeUnsupportedOperation
		if test.braced {
			c.id = "{" + c.id + "}"
			kind = errors.TypeInvalidArgument
		}
		h := wrappedHandoffProvider(t, e, 8, func(inner catalog.ControlClient) catalog.ControlClient { c.ControlClient = inner; return c })
		before, _ := e.fb.object(crRegistry)
		mark := len(e.fb.events())
		got, err := h.s.Pin(ctx, ptCursor(e))
		after, _ := e.fb.object(crRegistry)
		writes := len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry)))
		n := len(cwPoolRecord(t, h.cells).Cursors)
		if c.edited != test.wantErr || (err != nil) != test.wantErr || got.Registration.ID.IsZero() != test.wantErr ||
			test.wantErr && (rcCheckErr(err, true, kind, rcPermanent) != "" || writes != 0 || before.ETag != after.ETag || n != 0) ||
			!test.wantErr && (writes != 1 || n != 1 || len(ggRegistry(t, e).Registrations) != 2) {
			t.Fatalf("%s: edited %t, registry writes %d, cursor enrollments %d: %v", test.name, c.edited, writes, n, err)
		}
	}
}
