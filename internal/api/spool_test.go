package api

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type failingWriter struct{ err error }

func (f failingWriter) Write(p []byte) (int, error) { return 0, f.err }

func TestErrTrackingWriter_RemembersFirstWriteError(t *testing.T) {
	first := errors.New("first")
	w := &errTrackingWriter{w: failingWriter{err: first}}
	if _, err := w.Write([]byte("a")); err != first {
		t.Fatalf("expected the underlying error to propagate, got %v", err)
	}
	w.w = failingWriter{err: errors.New("second")}
	w.Write([]byte("b"))
	if w.err != first {
		t.Fatalf("expected the first error to be kept, got %v", w.err)
	}
}

func TestProbeTempDir(t *testing.T) {
	if err := ProbeTempDir(""); err != nil {
		t.Fatalf("OS default temp dir should be usable: %v", err)
	}
	if err := ProbeTempDir(t.TempDir()); err != nil {
		t.Fatalf("fresh temp dir should be usable: %v", err)
	}
	if err := ProbeTempDir(filepath.Join(t.TempDir(), "missing")); err == nil {
		t.Fatal("expected an error for a missing directory")
	}
	file := filepath.Join(t.TempDir(), "file")
	if err := os.WriteFile(file, []byte("x"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := ProbeTempDir(file); err == nil {
		t.Fatal("expected an error when the path is a file, not a directory")
	}
}

func TestAvailableBytes_ReportsSomethingPositive(t *testing.T) {
	avail, err := availableBytes(t.TempDir())
	if err != nil {
		t.Fatalf("availableBytes: %v", err)
	}
	if avail <= 0 {
		t.Fatalf("expected a positive free-space figure for a writable temp dir, got %d", avail)
	}
}
