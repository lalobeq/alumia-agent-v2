//go:build drill

// Package drills runs the three real binaries against each other and breaks
// them on purpose.
//
// Everything else in this project tests a package. These tests run processes:
// real sockets, real HTTP, a real SQLite file on a real disk, and a real signal
// to stop it. That is the only way to find the failures that live between the
// parts rather than inside them — and the only way the Phase 4 gate can be
// honest, since "the whole loop surviving each fault" is a claim about the
// whole loop.
//
// Behind a build tag because a suite that spawns processes and takes half a
// minute has no business running on every save. `make drill` runs it.
//
// What these cannot reach: the disk failing underneath a running agent. SQLite
// holds the outbox open, so removing the file or its permissions from outside
// changes nothing the agent notices — which means the sink refusing to
// acknowledge what it could not store, the single most important line in the
// program, is exercised in process by the relay's own tests and not here.
package drills

import (
	"context"
	"database/sql"
	"encoding/json"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	_ "modernc.org/sqlite"
)

const (
	agentBin  = "../bin/alumia-relay-agent"
	serverBin = "../bin/devserver"
	feedBin   = "../bin/fakefeed"
)

const apiKey = "sk-drill-not-a-real-key"

// TestMain builds the three binaries before running anything.
//
// It did not, at first, on the reasoning that a test which builds its own
// dependencies hides how long it takes and what it actually ran. That reasoning
// was wrong, and expensively so: `go test -tags drill` happily runs whatever is
// sitting in bin/, so a falsification run that left a broken agent there meant
// every drill afterwards was testing a binary the source no longer described.
// The drills reported a catastrophe that had already been fixed, and the twenty
// minutes spent chasing it is the argument. A stale binary is a worse thing to
// hide than a build.
func TestMain(m *testing.M) {
	for bin, pkg := range map[string]string{
		agentBin:  "./cmd/alumia-relay-agent",
		serverBin: "./cmd/devserver",
		feedBin:   "./cmd/fakefeed",
	} {
		cmd := exec.Command("go", "build", "-o", strings.TrimPrefix(bin, "../"), pkg)
		cmd.Dir = ".."
		if out, err := cmd.CombinedOutput(); err != nil {
			fmt.Fprintf(os.Stderr, "building %s: %v\n%s", pkg, err, out)
			os.Exit(1)
		}
	}
	os.Exit(m.Run())
}

// freePorts returns n ports nothing is listening on, and they are distinct.
//
// One at a time is the version that bites: each call listens on :0, closes, and
// returns the number, so the second call can legitimately be handed the port
// the first just released. Two of the three would then collide, devserver would
// win the race, and the agent's status page would log "could not bind; relaying
// anyway" exactly as it is designed to — leaving the soak to report that the
// agent had stopped answering when it was relaying perfectly. Holding all of
// them until the last is chosen makes that impossible.
func freePorts(t *testing.T, n int) []int {
	t.Helper()
	lns := make([]net.Listener, 0, n)
	ports := make([]int, 0, n)
	for range n {
		ln, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatalf("finding a free port: %v", err)
		}
		lns = append(lns, ln)
		ports = append(ports, ln.Addr().(*net.TCPAddr).Port)
	}
	for _, ln := range lns {
		ln.Close()
	}
	return ports
}

// proc is a running binary whose output a test can read after it has stopped.
type proc struct {
	cmd *exec.Cmd
	out *syncBuf
}

// maxCaptured is how much of a process's output is kept.
//
// A soak starts thousands of processes over four hours, and every one of them
// used to hold its entire output in memory until the test ended. What anybody
// reads when a drill fails is the last few lines, so that is what is kept: the
// tail, capped, and the front dropped as it fills.
const maxCaptured = 32 << 10

type syncBuf struct {
	mu sync.Mutex
	b  []byte
}

func (s *syncBuf) Write(p []byte) (int, error) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.b = append(s.b, p...)
	if len(s.b) > maxCaptured {
		s.b = s.b[len(s.b)-maxCaptured:]
	}
	return len(p), nil
}

func (s *syncBuf) String() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return string(s.b)
}

// start launches a process and registers nothing.
//
// t.Cleanup cannot be undone, so a helper that registered one per process would
// grow a list as long as the number of restarts a four-hour soak performs, and
// then unwind all of it at the end. Whoever starts a process here is close
// enough to know when it ends: a feed is waited for inline, and the world keeps
// one cleanup for whichever agent is current.
func start(t *testing.T, name string, args ...string) *proc {
	t.Helper()
	out := &syncBuf{}
	cmd := exec.Command(name, args...)
	cmd.Env = append(os.Environ(), "ALUMIA_UPLOAD_API_KEY="+apiKey)
	cmd.Stdout = out
	cmd.Stderr = out
	if err := cmd.Start(); err != nil {
		t.Fatalf("starting %s: %v", name, err)
	}
	return &proc{cmd: cmd, out: out}
}

// run starts a process that lives as long as the test does.
func run(t *testing.T, name string, args ...string) *proc {
	t.Helper()
	p := start(t, name, args...)
	t.Cleanup(func() { p.stop() })
	return p
}

// stop asks politely, then insists. A drill that leaves a process holding a
// port makes the next drill fail for a reason that has nothing to do with it.
//
// It returns the error from asking, if asking failed. On Windows it always
// does: Go cannot send an interrupt to another process there, and returns an
// error, so the process is killed at once. That was ignored until 21 Nov 2026,
// and a drill of the polite stop would have been a second drill of the kill;
// found by the verifier. Clean-up does not mind; stopAgent does.
func (p *proc) stop() error {
	if p.cmd.Process == nil {
		return nil
	}
	if err := p.cmd.Process.Signal(os.Interrupt); err != nil {
		p.cmd.Process.Kill()
		p.cmd.Wait()
		return err
	}

	done := make(chan struct{})
	go func() { p.cmd.Wait(); close(done) }()
	select {
	case <-done:
	case <-time.After(5 * time.Second):
		p.cmd.Process.Kill()
		<-done
	}
	return nil
}

// world is one drill's worth of running system.
type world struct {
	t          *testing.T
	dir        string
	agent      *proc
	server     *proc
	agentPort  int
	statusPort int
	boardURL   string
	statusURL  string
	outbox     string

	// One handle for the life of the world; see openOutbox.
	dbOnce    sync.Once
	db        *sql.DB
	agentOnce sync.Once
}

func newWorld(t *testing.T) *world {
	t.Helper()
	dir := t.TempDir()
	ports := freePorts(t, 3)
	w := &world{
		t: t, dir: dir, agentPort: ports[0], statusPort: ports[2],
		boardURL:  fmt.Sprintf("http://127.0.0.1:%d", ports[1]),
		statusURL: fmt.Sprintf("http://127.0.0.1:%d", ports[2]),
		outbox:    filepath.Join(dir, "outbox.db"),
	}

	w.server = run(t, serverBin, "-addr", fmt.Sprintf("127.0.0.1:%d", ports[1]))
	waitForHTTP(t, w.boardURL+"/api/state")

	w.writeConfig()
	w.startAgent()
	return w
}

func (w *world) writeConfig() {
	w.t.Helper()
	cfg := fmt.Sprintf(`agent_id = "drill-venue"

[[source]]
name = "start-finish"
listen = "127.0.0.1:%d"

[store]
path = %q
retention_days = 14

[status]
listen = "127.0.0.1:%d"

[upload]
endpoint = "%s/v1/passings"
batch_max_wait = "250ms"
timeout = "2s"
retry_min = "50ms"
retry_max = "400ms"

[feed]
idle_timeout = "10s"
`, w.agentPort, w.outbox, w.statusPort, w.boardURL)

	if err := os.WriteFile(filepath.Join(w.dir, "alumia.toml"), []byte(cfg), 0o600); err != nil {
		w.t.Fatalf("writing the config: %v", err)
	}
}

// startAgent starts it, or starts it again — restarting mid-drill is one of the
// faults, and the outbox is what has to make that survivable.
func (w *world) startAgent() {
	w.t.Helper()
	w.agent = start(w.t, agentBin, "run", "-config", filepath.Join(w.dir, "alumia.toml"))
	w.agentOnce.Do(func() {
		// One cleanup for the world, stopping whichever agent is current when
		// the test ends, rather than one per restart.
		w.t.Cleanup(func() { w.agent.stop() })
	})
	waitForTCP(w.t, fmt.Sprintf("127.0.0.1:%d", w.agentPort))
}

// stopAgent stops the agent politely, as a person at the keyboard or Windows
// stopping a service does, and skips the drill where that cannot be done.
func (w *world) stopAgent() {
	w.t.Helper()
	if err := w.agent.stop(); err != nil {
		w.t.Skipf("the agent could not be asked to stop (%v), so it was killed instead: this "+
			"drill is of a polite stop, which Go cannot send to another process on this system", err)
	}
}

// killAgent takes the process away without warning: no signal handler, no
// shutdown, no chance to finish what it was doing. The outbox is the only thing
// between that and a lost passing.
func (w *world) killAgent() {
	w.t.Helper()
	if w.agent.cmd.Process != nil {
		w.agent.cmd.Process.Kill()
		w.agent.cmd.Wait()
	}
}

// feed plays a race. runners*mats passings, in messages of up to fifty.
func (w *world) feed(t *testing.T, runners int, mats string, extra ...string) *proc {
	t.Helper()
	args := append([]string{
		"-addr", fmt.Sprintf("127.0.0.1:%d", w.agentPort),
		"-runners", fmt.Sprint(runners),
		"-mats", mats,
		"-length", "1s",
		"-resend", "500ms",
	}, extra...)

	// Waited for inline, so it needs no cleanup of its own — and a soak starts
	// thousands of these.
	p := start(t, feedBin, args...)
	if err := p.cmd.Wait(); err != nil && !allowFailure(extra) {
		t.Fatalf("the feed did not finish: %v\n%s", err, p.out)
	}
	return p
}

// allowFailure is true for the faults that end the session on purpose, where a
// non-zero exit is the point rather than a problem.
//
// Everything else must succeed, and saying so is not fussiness: the harness
// ignored the feed's exit code once, and a drill whose feed had failed to
// connect reported "nothing was queued" — blaming the outbox for a race that
// never happened.
func allowFailure(args []string) bool {
	for _, a := range args {
		if strings.Contains(a, "drop") || strings.Contains(a, "halfclose") {
			return true
		}
	}
	return false
}

func (w *world) fault(t *testing.T, body string) {
	t.Helper()
	resp, err := http.Post(w.boardURL+"/api/fault", "application/json", strings.NewReader(body))
	if err != nil {
		t.Fatalf("setting the fault: %v", err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("setting the fault %s: %s", body, resp.Status)
	}
}

type stats struct {
	Received   int `json:"received"`
	Stored     int `json:"stored"`
	Duplicates int `json:"duplicates"`
	Conflicts  int `json:"conflicts"`
	Rejected   int `json:"rejected"`
	Faulted    int `json:"faulted"`
}

func (w *world) stats(t *testing.T) stats {
	t.Helper()
	resp, err := http.Get(w.boardURL + "/api/state")
	if err != nil {
		t.Fatalf("reading the board: %v", err)
	}
	defer resp.Body.Close()

	var snap struct {
		Stats stats `json:"stats"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&snap); err != nil {
		t.Fatalf("decoding the board: %v", err)
	}
	return snap.Stats
}

type outbox struct {
	Total       int
	Pending     int
	Quarantined int
}

// openOutbox reads the agent's database directly, through one handle kept for
// the life of the world.
//
// Going round the agent's own API is on purpose: a drill that asked the agent
// how it was doing would be taking its word for it. Opening a new connection
// each time was not on purpose — the soak checks its invariants after every
// step, so four hours of that is tens of thousands of connections opened
// against a WAL file the agent is writing to, competing for the very lock the
// busy_timeout in its DSN exists to survive. database/sql pools; one handle is
// all this needs.
func openOutbox(t *testing.T, w *world) *sql.DB {
	t.Helper()
	w.dbOnce.Do(func() {
		db, err := sql.Open("sqlite", "file:"+w.outbox+"?_pragma=busy_timeout(5000)")
		if err != nil {
			t.Fatalf("opening the outbox: %v", err)
		}
		w.db = db
		t.Cleanup(func() { db.Close() })
	})
	return w.db
}

func (w *world) counts(t *testing.T) outbox {
	t.Helper()
	db := openOutbox(t, w)

	var o outbox
	q := func(sql string, into *int) {
		if err := db.QueryRow(sql).Scan(into); err != nil {
			t.Fatalf("%s: %v", sql, err)
		}
	}
	q(`SELECT count(*) FROM events`, &o.Total)
	q(`SELECT count(*) FROM events WHERE delivered_at IS NULL AND quarantined_at IS NULL`, &o.Pending)
	q(`SELECT count(*) FROM events WHERE quarantined_at IS NOT NULL`, &o.Quarantined)
	return o
}

// settle waits for the system to go quiet: everything the agent holds has been
// delivered, or the deadline says it never will be.
func (w *world) settle(t *testing.T, within time.Duration, want int) {
	t.Helper()
	deadline := time.Now().Add(within)
	for time.Now().Before(deadline) {
		if w.counts(t).Pending == 0 && w.stats(t).Stored >= want {
			return
		}
		time.Sleep(25 * time.Millisecond)
	}
	t.Fatalf("did not settle in %v: outbox %+v, server %+v", within, w.counts(t), w.stats(t))
}

func waitForTCP(t *testing.T, addr string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		c, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
		if err == nil {
			c.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("nothing listening on %s after 10s", addr)
}

func waitForHTTP(t *testing.T, url string) {
	t.Helper()
	deadline := time.Now().Add(10 * time.Second)
	for time.Now().Before(deadline) {
		ctx, cancel := context.WithTimeout(context.Background(), 200*time.Millisecond)
		req, _ := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
		resp, err := http.DefaultClient.Do(req)
		cancel()
		if err == nil {
			resp.Body.Close()
			return
		}
		time.Sleep(20 * time.Millisecond)
	}
	t.Fatalf("%s never answered", url)
}
