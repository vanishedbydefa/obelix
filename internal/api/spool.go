package api

import (
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"syscall"
)

// The streaming PUT handler spools every upload to a temp file while
// hashing it (design.md §6.1 step 2), so the spool directory needs as much
// free space as the largest upload. These helpers keep that path honest:
// check the space before accepting the body, tell a local write failure
// apart from a client that stopped sending, and refuse to start at all
// with a spool directory obelixd can't actually write to.

// errTrackingWriter remembers the first error its underlying writer
// returned. io.Copy folds read and write errors into one return value;
// the handler needs to know which side failed, because a disk-full spool
// is the server's problem (5xx) while a dropped body is the client's (4xx).
type errTrackingWriter struct {
	w   io.Writer
	err error
}

func (t *errTrackingWriter) Write(p []byte) (int, error) {
	n, err := t.w.Write(p)
	if err != nil && t.err == nil {
		t.err = err
	}
	return n, err
}

// isDiskFull reports whether err is the OS's "no space left on device".
func isDiskFull(err error) bool {
	return errors.Is(err, syscall.ENOSPC) || isDiskFullPlatform(err)
}

// spoolDir resolves the configured upload temp dir to what os.CreateTemp
// will actually use, so logs name the real directory rather than "".
func spoolDir(configured string) string {
	if configured != "" {
		return configured
	}
	return os.TempDir()
}

// ProbeTempDir verifies at startup that dir (or the OS default when empty)
// exists and is writable by this process - a bind-mounted volume owned by
// the wrong user would otherwise only surface as a 500 on the first large
// upload, long after the container reported healthy.
func ProbeTempDir(dir string) error {
	dir = spoolDir(dir)
	info, err := os.Stat(dir)
	if err != nil {
		return fmt.Errorf("upload temp dir %q: %w", dir, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("upload temp dir %q is not a directory", dir)
	}
	f, err := os.CreateTemp(dir, "obelix-probe-*")
	if err != nil {
		return fmt.Errorf("upload temp dir %q is not writable: %w", dir, err)
	}
	name := f.Name()
	f.Close()
	if err := os.Remove(name); err != nil {
		return fmt.Errorf("upload temp dir %q: could not remove probe file: %w", filepath.Clean(dir), err)
	}
	return nil
}
