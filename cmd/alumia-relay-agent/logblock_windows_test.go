//go:build windows

package main

import (
	"os"
	"testing"
)

// blockRename makes renaming the log file fail until release is called, the
// way it fails at a venue: another program holds the file open. Go opens files
// without FILE_SHARE_DELETE, so a handle from os.Open is enough, as a log
// viewer's is.
func blockRename(t *testing.T, file string) (release func()) {
	t.Helper()
	f, err := os.Open(file)
	if err != nil {
		t.Fatal(err)
	}
	release = func() { f.Close() }
	t.Cleanup(release)
	if err := os.Rename(file, file+".probe"); err == nil {
		os.Rename(file+".probe", file)
		t.Fatal("an open handle did not stop the rename, so this proves nothing")
	}
	return release
}

// fillDisk has no stand-in here: Windows has no limit on file size that a
// process can set on itself, and filling a real disk on a CI machine is not
// something to do to it. The code under test is the same on both.
func fillDisk(t *testing.T, file string) (free func()) {
	t.Helper()
	t.Skip("no way here to make the log's writes fail as a full disk does")
	return nil
}
