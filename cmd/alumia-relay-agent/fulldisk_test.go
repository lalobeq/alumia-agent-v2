package main

import (
	"fmt"
	"io"
	"os"
	osexec "os/exec"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"gopkg.in/natefinch/lumberjack.v2"
)

// The full-disk tests write in a process of their own. The limit on file size
// that stands in for the disk applies to the whole process, and in this one it
// once caught the test framework's own record file: CI failed on 21 Nov 2026
// with "can't write testlog.txt: file too large", although every test had
// passed. Whether it happens depends on when the framework saves that file,
// so it passed twice before. In a child, the limit reaches only the log under
// test.
const (
	fullDiskDir      = "ALUMIA_FULL_DISK_DIR"
	fullDiskScenario = "ALUMIA_FULL_DISK_SCENARIO"
)

// fullDiskRun runs TestFullDiskWriter in a child process, in a new folder, and
// returns every log file it left there.
func fullDiskRun(t *testing.T, scenario string) string {
	t.Helper()
	dir := t.TempDir()
	cmd := osexec.Command(os.Args[0], "-test.run=^TestFullDiskWriter$", "-test.v")
	cmd.Env = append(os.Environ(), fullDiskDir+"="+dir, fullDiskScenario+"="+scenario)
	out, err := cmd.CombinedOutput()
	if strings.Contains(string(out), "--- SKIP: TestFullDiskWriter") {
		t.Skipf("the writer skipped:\n%s", out)
	}
	if err != nil {
		t.Fatalf("the writer failed: %v\n%s", err, out)
	}
	all, _ := logFiles(t, dir)
	return all
}

// TestFullDiskWriter is the child's half of the two tests below; run any other
// way it skips. It fills the disk under one write, frees it, and goes on
// writing, with the clock moved past the retry either before space is freed or
// after a few lines.
func TestFullDiskWriter(t *testing.T) {
	dir, scenario := os.Getenv(fullDiskDir), os.Getenv(fullDiskScenario)
	if dir == "" {
		t.Skip("runs only as the child of the full-disk tests")
	}
	name := filepath.Join(dir, "relay.log")
	now := time.Now()
	w := &keepLogging{
		rotating: &lumberjack.Logger{Filename: name, MaxSize: 1, MaxBackups: 2},
		now:      func() time.Time { return now },
		note: func(w io.Writer, msg string, args ...any) {
			fmt.Fprintln(w, append([]any{msg}, args...)...)
		},
	}
	defer w.Close()

	io.WriteString(w, "FIRST\n")
	free := fillDisk(t, name)
	_, err := io.WriteString(w, "WHILE-THE-DISK-IS-FULL\n")
	if scenario == "full-until-retry" {
		now = now.Add(rotationRetry + time.Second)
	}
	free()
	if err == nil {
		t.Fatal("a write with the disk full did not fail, so this proves nothing")
	}

	switch scenario {
	case "freed-before-retry":
		for i := range 5 {
			fmt.Fprintf(w, "AFTER-SPACE-WAS-FREED-%d\n", i)
		}
		now = now.Add(rotationRetry + time.Second)
		for i := range 5 {
			fmt.Fprintf(w, "AFTER-THE-RETRY-%d\n", i)
		}
	case "full-until-retry":
		io.WriteString(w, "AFTER-THE-RETRY\n")
	default:
		t.Fatalf("%s=%q: no such scenario", fullDiskScenario, scenario)
	}
}

// A write that fails for a reason other than a rename, a full disk say, left
// lumberjack's file open at the position its own writes had reached. The lines
// that came next were added to the end through a second handle, and after the
// retry lumberjack wrote at its old position, over all of them. The note saying
// why was lost too, written while nothing fitted. Found by the verifier on 21
// Nov 2026, on a disk that was really full.
func TestAFullDiskDoesNotCostTheLinesAfterIt(t *testing.T) {
	all := fullDiskRun(t, "freed-before-retry")
	want := []string{"FIRST"}
	for i := range 5 {
		want = append(want, fmt.Sprintf("AFTER-SPACE-WAS-FREED-%d", i))
	}
	for i := range 5 {
		want = append(want, fmt.Sprintf("AFTER-THE-RETRY-%d", i))
	}
	want = append(want, "writing the log failed", "works again")
	for _, line := range want {
		if !strings.Contains(all, line) {
			t.Errorf("%q is in no file:\n%s", line, all)
		}
	}
	if !strings.Contains(all, "file too large") {
		t.Errorf("the note does not say why writing failed:\n%s", all)
	}
}

// A disk full for the whole minute lets no line through to say why writing
// failed. It is said when writing works again, before saying that it does.
func TestAFailureNoLineGotPastIsSaidWhenWritingWorks(t *testing.T) {
	all := fullDiskRun(t, "full-until-retry")
	failed, works := strings.Index(all, "writing the log failed"), strings.Index(all, "works again")
	if failed < 0 || works < failed || !strings.Contains(all, "file too large") {
		t.Errorf("want why writing failed, then that it works again:\n%s", all)
	}
}
