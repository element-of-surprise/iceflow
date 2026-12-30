//go:build !((linux && !android) || (darwin && !ios))

package staging

import (
	"fmt"
	"runtime"

	"github.com/element-of-surprise/iceflow/service/context"
)

// observeSpace is [ObserveSpace] on every platform but Linux and Darwin, including Android and iOS: before it checks
// its arguments or touches the filesystem, it returns the zero Space with a permanent UnsupportedOperation error,
// never a successful zero Space.
func observeSpace(ctx context.Context, _ string) (Space, error) {
	return Space{}, unsupported(ctx, fmt.Errorf("filesystem space observation is not supported on %s", runtime.GOOS))
}
