package catalog_test

import (
	"testing"
	"uuid"

	"github.com/element-of-surprise/iceflow/service/catalog"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestCursorOperationID checks that an ID already used for a foreign identity or another cursor's same transition
// cannot spend the cursor's insertion, renewal or release enrollment. Each refusal is followed by a fresh request.
func TestCursorOperationID(t *testing.T) {
	t.Parallel()
	tests := []struct {
		stage  string
		cursor bool
	}{
		{"insert", false}, {"renew", false}, {"release", false},
		{"insert", true}, {"renew", true}, {"release", true},
	}
	for _, test := range tests {
		stage := test.stage
		ctx := t.Context()
		e := newGGEnv(t, ggOptions{})
		c := new(clearIDClient)
		h := wrappedHandoffProvider(t, e, 16, func(inner catalog.ControlClient) catalog.ControlClient {
			c.ControlClient = inner
			return c
		})
		call := ptCursor(e)
		var foreign uuid.UUID
		if test.cursor {
			foreign = uuid.New()
			if stage == "insert" {
				c.installID = foreign
			}
			old, err := h.s.Pin(ctx, call)
			if err != nil {
				t.Fatal(err)
			}
			c.installID = uuid.Nil()
			c.identity, c.reuse = foreign, stage == "renew"
			if stage == "renew" {
				if _, err := h.s.Renew(ctx, old.Registration); err != nil {
					t.Fatal(err)
				}
			}
			c.reuse = stage == "release"
			if err := h.s.Release(ctx, catalog.ReleaseArgs{Registration: old.Registration}); err != nil {
				t.Fatal(err)
			}
			c.reuse = false
		} else {
			_ = ptDurable(t, e, rcProcess{s: h.s}) // Only Identify runs; the durable read is never pinned.
			foreign = c.identity
		}
		if foreign == uuid.Nil() {
			t.Fatal("foreign transaction has no identity create")
		}
		var pin catalog.Pinned
		var err error
		if stage != "insert" {
			pin, err = h.s.Pin(ctx, call)
			if err != nil {
				t.Fatal(err)
			}
		}
		if err := h.recoverPool(); err != nil {
			t.Fatal(err)
		}
		transition := func() error {
			switch stage {
			case "insert":
				pin, err = h.s.Pin(ctx, call)
				return err
			case "renew":
				_, err := h.s.Renew(ctx, pin.Registration)
				return err
			default:
				return h.s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration})
			}
		}
		before, _ := e.fb.object(crRegistry)
		mark := len(e.fb.events())
		c.identity, c.installID, c.reuse = foreign, foreign, true
		err = transition()
		c.installID, c.reuse = uuid.Nil(), false
		if msg := rcCheckErr(err, true, errors.TypeIdempotencyMismatch, rcPermanent); msg != "" {
			t.Errorf("%s refused duplicate: %s", stage, msg)
			continue
		}
		after, _ := e.fb.object(crRegistry)
		if after.ETag != before.ETag || len(cwWrites(e.fb.events()[mark:], e.fb.on(fakePut, crRegistry))) != 0 {
			t.Errorf("%s changed the registry", stage)
		}
		if err := h.recoverPool(); err != nil {
			t.Errorf("%s left an unconfirmed enrollment: %v", stage, err)
			continue
		}
		if err := transition(); err != nil {
			t.Errorf("%s refused fresh operation: %v", stage, err)
			continue
		}
		if stage != "release" {
			if err := h.s.Release(ctx, catalog.ReleaseArgs{Registration: pin.Registration}); err != nil {
				t.Errorf("%s release: %v", stage, err)
			}
		}
		if err := h.recoverPool(); err != nil || len(ggRegistry(t, e).Registrations) != 0 {
			t.Errorf("%s failed to finish: %v", stage, err)
		}
	}
}
