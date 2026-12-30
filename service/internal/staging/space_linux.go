//go:build linux && !android

package staging

import "syscall"

// statfsReport returns the report of st in Linux's fragment size, Frsize, the unit in which statfs counts f_blocks,
// f_bfree and f_bavail, and never in Bsize, the optimal transfer block size. Frsize is an integer of at most 32 bits
// or an int64, depending on the architecture, so its conversion to an int64 is exact.
func statfsReport(st *syscall.Statfs_t) report {
	return report{unit: int64(st.Frsize), total: st.Blocks, free: st.Bfree, available: st.Bavail}
}
