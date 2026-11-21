//go:build !windows

package main

import (
	"os"
	"path/filepath"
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
