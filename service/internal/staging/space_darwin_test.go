//go:build darwin && !ios

package staging

import (
	"syscall"
	"testing"

	"github.com/gostdlib/base/values/sizes"
)

// TestStatfsReport checks that a Darwin report is counted in the fundamental block size, Bsize, rather than the optimal
// transfer size, Iosize, which differs from it in every row, and that a zero Bsize is refused even beside a valid
// Iosize.
func TestStatfsReport(t *testing.T) {
	t.Parallel()
	tests := []struct {
		name    string
		st      syscall.Statfs_t
		want    Space
		wantErr bool
	}{
		{
			name: "Success: 4 KiB blocks with 1 MiB transfers",
			st:   syscall.Statfs_t{Bsize: 4 * sizes.KiB, Iosize: sizes.MiB, Blocks: 30, Bfree: 20, Bavail: 10},
			want: Space{TotalBytes: 30 * 4 * sizes.KiB, FreeBytes: 20 * 4 * sizes.KiB, AvailableBytes: 10 * 4 * sizes.KiB},
		},
		{
			name: "Success: 64 KiB blocks with 4 KiB transfers",
			st:   syscall.Statfs_t{Bsize: 64 * sizes.KiB, Iosize: 4 * sizes.KiB, Blocks: 30, Bfree: 20, Bavail: 10},
			want: Space{TotalBytes: 30 * 64 * sizes.KiB, FreeBytes: 20 * 64 * sizes.KiB, AvailableBytes: 10 * 64 * sizes.KiB},
		},
		{
			name:    "Error: zero Bsize with a 1 MiB Iosize",
			st:      syscall.Statfs_t{Iosize: sizes.MiB, Blocks: 30, Bfree: 20, Bavail: 10},
			wantErr: true,
		},
	}
	for _, test := range tests {
		got, err := statfsReport(&test.st).space()
		if (err != nil) != test.wantErr {
			t.Errorf("TestStatfsReport(%s): got err == %v, wantErr == %t", test.name, err, test.wantErr)
		}
		if got != test.want {
			t.Errorf("TestStatfsReport(%s): got %+v, want %+v", test.name, got, test.want)
		}
	}
}
