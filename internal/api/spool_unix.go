//go:build !windows

package api

import "syscall"

// availableBytes reports how many bytes an unprivileged process can still
// write under dir, or -1 if the platform can't say.
func availableBytes(dir string) (int64, error) {
	var st syscall.Statfs_t
	if err := syscall.Statfs(spoolDir(dir), &st); err != nil {
		return -1, err
	}
	return int64(uint64(st.Bavail) * uint64(st.Bsize)), nil
}

func isDiskFullPlatform(error) bool { return false }
