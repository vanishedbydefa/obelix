//go:build windows

package api

import (
	"errors"

	"golang.org/x/sys/windows"
)

// availableBytes reports how many bytes this process can still write under
// dir, or -1 if the platform can't say.
func availableBytes(dir string) (int64, error) {
	path, err := windows.UTF16PtrFromString(spoolDir(dir))
	if err != nil {
		return -1, err
	}
	var free, total, totalFree uint64
	if err := windows.GetDiskFreeSpaceEx(path, &free, &total, &totalFree); err != nil {
		return -1, err
	}
	return int64(free), nil
}

func isDiskFullPlatform(err error) bool {
	return errors.Is(err, windows.ERROR_DISK_FULL) || errors.Is(err, windows.ERROR_HANDLE_DISK_FULL)
}
