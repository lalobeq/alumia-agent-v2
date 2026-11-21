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
