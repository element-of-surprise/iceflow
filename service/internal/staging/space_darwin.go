//go:build darwin && !ios

package staging

import "syscall"

// statfsReport returns the report of st in Darwin's fundamental block size, Bsize, the unit in which statfs counts
// f_blocks, f_bfree and f_bavail, and never in Iosize, the optimal transfer block size. Bsize is a uint32, so its
// conversion to an int64 is exact.
func statfsReport(st *syscall.Statfs_t) report {
	return report{unit: int64(st.Bsize), total: st.Blocks, free: st.Bfree, available: st.Bavail}
}
