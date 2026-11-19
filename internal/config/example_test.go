package config

import (
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// The example lives at the repository root, and go test runs in the package
// directory. If it ever moves, these tests fail loudly rather than skipping.
const examplePath = "../../alumia.example.toml"

func TestExampleIsDeliberatelyIncomplete(t *testing.T) {
	// As shipped it must fail on exactly the settings nobody but the operator
	// can supply, and on nothing else. Anything extra turns the first run from
	// a checklist into a wall of noise; anything missing means a copied file
	// starts up and reports a season of passings as somebody else.
	t.Setenv(EnvAPIKey, "")

	cfg, err := Load(examplePath)
	if err != nil {
		t.Fatalf("the example must at least parse: %v", err)
	}

	errs := problems(t, cfg.Validate())
	want := []string{"agent_id", "upload.endpoint", "upload.api_key"}

	if len(errs) != len(want) {
		t.Errorf("got %d problems, want %d", len(errs), len(want))
		for _, e := range errs {
			t.Errorf("  - %v", e)
		}
	}
	for _, key := range want {
		if !mentions(errs, key) {
			t.Errorf("no problem mentions %s", key)
		}
	}
}

// A commented-out setting: "# retry_max = \"60s\"" but not a line of prose.
//
// The optional \r before the end of the line is for Windows, where git checks
// the example out with \r\n line endings. Without it "# [[source]]" did not
// match, because the line ends "]]\r", so the table stayed commented out and
// its settings landed under the one before. The \r is kept rather than
// dropped, so on Windows the loader is also shown to read a \r\n file.
var commentedSetting = regexp.MustCompile(`(?m)^# (\[\[source\]\]|[a-z_]+ = [^\r\n]*)(\r?)$`)

func TestEveryCommentedSettingInTheExampleIsARealKey(t *testing.T) {
	// Rename a key in this package and the example goes on naming the old one.
	// Nothing notices until somebody at a venue uncomments that line and gets
	// "unknown config keys" back. Uncommenting all of them here checks every
	// name in the file against the struct tags at once.
	t.Setenv(EnvAPIKey, "sk-PRETEND")

	raw, err := os.ReadFile(examplePath)
	if err != nil {
		t.Fatalf("reading the example: %v", err)
	}

	filled := commentedSetting.ReplaceAll(raw, []byte("${1}${2}"))

	// Without this the test would pass on a file whose format had changed
	// enough that nothing was uncommented at all, which proves nothing.
	if !strings.Contains(string(filled), "\nagent_id = ") {
		t.Fatal("uncommenting matched nothing; the example's format has changed")
	}

	path := filepath.Join(t.TempDir(), "alumia.toml")
	if err := os.WriteFile(path, filled, 0o600); err != nil {
		t.Fatalf("writing the filled-in copy: %v", err)
	}

	cfg, err := Load(path)
	if err != nil {
		t.Fatalf("the example with every setting enabled should load: %v", err)
	}
	if err := cfg.Validate(); err != nil {
		t.Fatalf("the example with every setting enabled should validate:\n%v", err)
	}
}
