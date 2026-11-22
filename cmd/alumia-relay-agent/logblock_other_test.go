//go:build !windows

package main

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

// blockRename makes renaming the log file fail until release is called.
//
// On Windows the rename fails while another program holds the file open, which
// is what a log viewer does; a Mac never refuses that, so here it fails the
// other way a rename can, in a folder that cannot be written. What is under
// test is what happens to the lines after the rename fails, not why it failed.
func blockRename(t *testing.T, file string) (release func()) {
	t.Helper()
	dir := filepath.Dir(file)
	if err := os.Chmod(dir, 0o555); err != nil {
		t.Fatal(err)
	}
	release = func() { os.Chmod(dir, 0o755) }
	t.Cleanup(release)
	if err := os.Rename(file, file+".probe"); err == nil {
		os.Rename(file+".probe", file)
		release()
		t.Skip("a read-only folder does not stop a rename here; running as root?")
	}
	return release
}

// fillDisk makes every write past the log file's present size fail until free
// is called, as a full disk does. A limit on file size stands in for the disk:
// it fills nothing and is undone at once. It applies to every file the process
// writes, the test framework's own included, which is why only the child in
// fulldisk_test.go calls it.
func fillDisk(t *testing.T, file string) (free func()) {
	t.Helper()
	fi, err := os.Stat(file)
	if err != nil {
		t.Fatal(err)
	}
	var old syscall.Rlimit
	if err := syscall.Getrlimit(syscall.RLIMIT_FSIZE, &old); err != nil {
		t.Fatal(err)
	}
	full := old
	full.Cur = uint64(fi.Size())
	if err := syscall.Setrlimit(syscall.RLIMIT_FSIZE, &full); err != nil {
		t.Fatal(err)
	}
	free = func() { syscall.Setrlimit(syscall.RLIMIT_FSIZE, &old) }
	t.Cleanup(free)
	return free
}
