package main

import (
	"testing"

	"github.com/element-of-surprise/iceflow/service/context"
	"github.com/element-of-surprise/iceflow/service/errors"
)

// TestSignalCancellation distinguishes the normal Serve return from a fault that wraps the same sentinel.
func TestSignalCancellation(t *testing.T) {
	t.Parallel()
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	canceled := errors.E(ctx, errors.CatRequest, errors.TypeCanceled, context.Canceled)
	fault := errors.E(ctx, errors.CatInternal, errors.TypeInternal, context.Canceled)
	for _, test := range []struct {
		name string
		ctx  context.Context
		err  error
		want bool
	}{
		{"Success: signal ended Serve", ctx, canceled, true},
		{"Error: no signal", t.Context(), canceled, false},
		{"Error: serving fault with a canceled cause", ctx, fault, false},
		{"Error: cancellation and listener failure", ctx, errors.Join(canceled, errors.New("listener close failed")), false},
	} {
		if got := signalCancellation(test.ctx, test.err); got != test.want {
			t.Errorf("%s: treated as signal cancellation=%t, want %t", test.name, got, test.want)
		}
	}
}
