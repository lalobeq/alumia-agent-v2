package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"sort"
	"time"

	"github.com/lalobeq/alumia-agent-v2/internal/config"
	"github.com/lalobeq/alumia-agent-v2/internal/store"
)

// Reconciliation answers one question — did everything get through? — and it
// answers it by comparing identities rather than totals.
//
// Two counts can agree while the two sides hold different events: the same
// number of passings, and not the same passings. A row count would have said
// yes to that, and it is the failure worth building a whole command to catch,
// because it is the one nobody notices until a runner asks where their time
// went.
//
// It asks the server rather than reading the outbox's own delivered_at column,
// and that is the point. "The agent believes it sent this" is precisely the
// belief under test.

// resendCeiling is the share of the window the tool will requeue without being
// told twice.
//
// The dangerous case is not a server that lost data; it is an answer that is
// wrong. A misconfigured URL, a wrong agent filter or an empty page all read as
// "the server has nothing", and a tool that repaired on that would push a whole
// race back through an uploader at the moment the far end is already unhappy.
// Above this share it stops and says so.
const resendCeiling = 0.25

type reconcileResult struct {
	Window   time.Duration
	Mine     int
	Theirs   int
	Missing  []string // the agent holds it, the server does not
	Extra    []string // the server holds it, the agent does not
	Twice    []string // the server holds it more than once
	Requeued int
}

func (r reconcileResult) agreed() bool {
	return len(r.Missing) == 0 && len(r.Extra) == 0 && len(r.Twice) == 0
}

// fetchIDs asks the server what it holds for this agent in the window.
func fetchIDs(ctx context.Context, client *http.Client, url, key, agentID string, since time.Time) ([]string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, nil)
	if err != nil {
		return nil, fmt.Errorf("building the request: %w", err)
	}
	q := req.URL.Query()
	q.Set("agent_id", agentID)
	q.Set("since", since.UTC().Format(time.RFC3339))
	req.URL.RawQuery = q.Encode()
	req.Header.Set("Authorization", "Bearer "+key)

	resp, err := client.Do(req)
	if err != nil {
		// Without the URL: it can carry a query string, and an error that
		// quotes it is an error that could quote a credential. client.Do's
		// error quotes it, which the comment here once said it did not.
		return nil, fmt.Errorf("asking the server: %w", withoutURL(err))
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
	}()

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return nil, fmt.Errorf("the server answered %s, a redirect, and redirects are not followed "+
			"with the upload key: point -ids-url at the address that answers", resp.Status)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, fmt.Errorf("the server answered %s", resp.Status)
	}

	var body struct {
		IDs   []string `json:"ids"`
		Count *int     `json:"count"`
	}
	if err := json.NewDecoder(resp.Body).Decode(&body); err != nil {
		return nil, fmt.Errorf("reading what the server holds: %w", err)
	}
	// The contract asks for every id in one answer. A server that says how
	// many it holds and lists fewer has paged it, and the rest would read as
	// missing.
	if body.Count != nil && *body.Count != len(body.IDs) {
		return nil, fmt.Errorf("the server says it holds %d and listed %d: an answer in pages? "+
			"The contract asks for every id in one response", *body.Count, len(body.IDs))
	}
	return body.IDs, nil
}

// idsURL is where the server answers. Derived from upload.endpoint so that a
// working configuration needs no second URL, and overridable because the real
// server's routing is not this project's to decide.
//
// /ids goes on the end of the endpoint's path, not of its text. Added to the
// text, an endpoint with a query put /ids inside the query, and the server was
// asked at the upload path. Found by the verifier on 20 Nov 2026.
func idsURL(cfg config.Config, override string) string {
	if override != "" {
		return override
	}
	u, err := url.Parse(cfg.Upload.Endpoint)
	if err != nil {
		return cfg.Upload.Endpoint // refused by Validate long before this
	}
	u = u.JoinPath("ids")
	u.Fragment = ""
	return u.String()
}

// reconcile compares the two sides and, if asked, repairs.
func reconcile(ctx context.Context, cfg config.Config, opts reconcileOptions) (reconcileResult, error) {
	res := reconcileResult{Window: opts.Window}

	// A timeout of zero is no timeout at all to http.Client: a server that
	// took the request and never answered kept the command waiting for ever.
	// Found by the verifier on 21 Nov 2026.
	if opts.Timeout <= 0 {
		return res, fmt.Errorf("-timeout %s: it has to be more than zero, or a server that "+
			"never answers is waited for for ever", opts.Timeout)
	}

	// Passings older than the retention have been pruned here, so a window
	// reaching further back would report every one the server still holds as
	// one this agent does not.
	if keep := time.Duration(cfg.Store.RetentionDays) * 24 * time.Hour; opts.Window > keep {
		return res, fmt.Errorf("-since %s reaches back past store.retention_days (%d days): "+
			"passings older than that have been pruned from the outbox, and every one the server "+
			"still holds would read as extra", opts.Window, cfg.Store.RetentionDays)
	}

	// The upload key goes only where uploads go, the ping's rule. -ids-url is
	// a URL somebody types, and a mistyped one should cost a refusal rather
	// than the key.
	ask := idsURL(cfg, opts.IDsURL)
	if !sameHost(ask, cfg.Upload.Endpoint) {
		return res, fmt.Errorf("-ids-url %s is not on the scheme, host and port of upload.endpoint (%s), "+
			"and the upload key is sent nowhere else", redactURL(ask), redactURL(cfg.Upload.Endpoint))
	}

	// An outbox that is there, never one made for the occasion. store.Open
	// creates what is missing, so a store.path pointing somewhere new compared
	// an empty outbox with the server and reported on that.
	if _, err := os.Stat(cfg.Store.Path); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return res, fmt.Errorf("there is no outbox at %s (store.path). reconcile reads the "+
				"outbox the agent writes, and does not make one: check that this is the "+
				"configuration the agent runs with", cfg.Store.Path)
		}
		return res, fmt.Errorf("the outbox at %s (store.path): %w", cfg.Store.Path, err)
	}
	st, err := store.Open(cfg.Store.Path)
	if err != nil {
		return res, err
	}
	defer st.Close()

	// One moment for both ends, cut to whole seconds, because that is what the
	// server is sent: RFC 3339 as the contract's example writes it. The outbox
	// was asked to the millisecond, so a passing in between was one "the server
	// has and this agent does not". Found by the verifier on 20 Nov 2026.
	//
	// The server first, then the outbox. The agent goes on storing and
	// sending while this runs, so whichever side is read second can hold
	// passings the first did not. Read first, the outbox missed a passing
	// stored and delivered while the server was answering, and the report
	// called it one the server has and this agent does not: false, and a
	// failure. Read second, such a passing can only show as one the server
	// does not have, which was true when it was asked, as it is for any
	// passing still waiting to be sent. With -resend it is sent again, and the
	// server absorbs the repeat, because every passing is named by what it
	// says. Found by the verifier on 21 Nov 2026.
	since := time.Now().Add(-opts.Window).Truncate(time.Second)
	theirs, err := fetchIDs(ctx, noRedirects(opts.Timeout), ask,
		cfg.Upload.APIKey.Reveal(), cfg.AgentID, since)
	if err != nil {
		return res, err
	}

	mine, err := st.IDsSince(ctx, since)
	if err != nil {
		return res, err
	}

	res.Mine, res.Theirs = len(mine), len(theirs)
	res.Missing, res.Extra = difference(mine, theirs)
	res.Twice = heldTwice(theirs)

	if !opts.Resend || len(res.Missing) == 0 {
		return res, nil
	}

	// The guards. Both are about an answer that is wrong rather than data that
	// is lost, and both are overridable, because a server that genuinely lost a
	// race is a real thing and somebody has to be able to say so.
	//
	// The first is strictly redundant as arithmetic — an empty answer means
	// everything is missing, which is always over the ceiling — and it is here
	// for the sentence it produces. "The server reports nothing at all" points
	// at a wrong URL or a wrong agent_id; "100% is missing" points at the data.
	// One of those is nearly always the truth and the other nearly never is.
	if !opts.Force {
		if res.Theirs == 0 && res.Mine > 0 {
			return res, fmt.Errorf(
				"the server reports nothing at all for %s while the outbox holds %d: "+
					"that is more likely a wrong endpoint or agent_id than a lost race. "+
					"Check the report, then pass -force if you mean it",
				cfg.AgentID, res.Mine)
		}
		if share := float64(len(res.Missing)) / float64(res.Mine); share > resendCeiling {
			return res, fmt.Errorf(
				"%d of %d passings (%.0f%%) are missing, which is over the %.0f%% this will "+
					"resend unasked. Check the report, then pass -force if you mean it",
				len(res.Missing), res.Mine, share*100, resendCeiling*100)
		}
	}

	n, err := st.Requeue(ctx, res.Missing)
	if err != nil {
		return res, err
	}
	res.Requeued = n
	return res, nil
}

type reconcileOptions struct {
	Window  time.Duration
	IDsURL  string
	Timeout time.Duration
	Resend  bool
	Force   bool
}

// difference is the whole idea. Each id is listed once: the outbox holds each
// passing once, and a passing the server holds twice is still one passing it
// has, which heldTwice reports. An extra one held twice was listed, and
// counted, twice. Found by the verifier on 21 Nov 2026.
func difference(mine, theirs []string) (missing, extra []string) {
	m := make(map[string]bool, len(mine))
	for _, id := range mine {
		m[id] = true
	}
	t := make(map[string]bool, len(theirs))
	for _, id := range theirs {
		t[id] = true
	}

	for _, id := range mine {
		if !t[id] {
			missing = append(missing, id)
		}
	}
	for _, id := range theirs {
		if !m[id] {
			extra = append(extra, id)
			m[id] = true // listed now; a second copy is not a second passing
		}
	}
	sort.Strings(missing)
	sort.Strings(extra)
	return missing, extra
}

// heldTwice lists, once each, the ids that appear more than once. Comparing
// sets keeps one copy of each, so a passing the server holds twice read as
// agreement, beside a count one higher than this agent's.
func heldTwice(ids []string) []string {
	seen := make(map[string]int, len(ids))
	var twice []string
	for _, id := range ids {
		seen[id]++
		if seen[id] == 2 {
			twice = append(twice, id)
		}
	}
	sort.Strings(twice)
	return twice
}

// report writes what was found, in the order somebody reads it: the answer
// first, then the evidence.
func report(w io.Writer, agentID string, r reconcileResult) {
	fmt.Fprintf(w, "\n%s, over the last %s\n\n", agentID, r.Window)
	fmt.Fprintf(w, "  in this agent's outbox   %d\n", r.Mine)
	fmt.Fprintf(w, "  at the server            %d\n\n", r.Theirs)

	switch {
	case r.agreed():
		fmt.Fprintf(w, "  the same %d passings, by identity. Nothing is missing.\n", r.Mine)
	default:
		if len(r.Missing) > 0 {
			fmt.Fprintf(w, "  %d the server does not have:\n", len(r.Missing))
			writeIDs(w, r.Missing)
		}
		if len(r.Extra) > 0 {
			// Inside the window this is odd rather than harmful: the server
			// holding something this agent never stored means it came from
			// somewhere else, or the window is being read differently at the
			// two ends.
			fmt.Fprintf(w, "  %d the server has and this agent does not:\n", len(r.Extra))
			writeIDs(w, r.Extra)
		}
		if len(r.Twice) > 0 {
			// A double count at the server: the result there shows one
			// passing as two, and resending cannot fix that.
			fmt.Fprintf(w, "  %d the server holds more than once:\n", len(r.Twice))
			writeIDs(w, r.Twice)
		}
	}
	if r.Requeued > 0 {
		// Said out loud, because the exit code will be non-zero and somebody
		// who has just repaired something successfully deserves to know why.
		// The two sides do not agree yet: requeueing schedules agreement, it
		// does not create it, and the uploader is what delivers on that.
		fmt.Fprintf(w, "\n  requeued %d for sending again. The two sides will not agree\n"+
			"  until the agent has sent them, so this run still reports a difference.\n",
			r.Requeued)
	}
	fmt.Fprintln(w)
}

// writeIDs prints at most a screenful. The whole list is rarely what somebody
// wants at a terminal, and the count above it is the number that matters.
func writeIDs(w io.Writer, ids []string) {
	const show = 20
	for i, id := range ids {
		if i == show {
			fmt.Fprintf(w, "    … and %d more\n", len(ids)-show)
			break
		}
		fmt.Fprintf(w, "    %s\n", id)
	}
}

const reconcileUsage = `alumia-relay-agent reconcile — compare this agent's outbox with the server,
by identity rather than by count.

usage:
  alumia-relay-agent reconcile -config <file> [flags]

  -config <file>    the configuration the agent runs with (required)
  -since <window>   how far back to compare, e.g. 6h; at most store.retention_days
                    (default 24h)
  -ids-url <url>    where the server lists what it holds, if not upload.endpoint
                    with /ids on the end; it has to be on the same scheme, host
                    and port as upload.endpoint, because it is sent the upload key
  -timeout <d>      how long to wait for the server (default 30s)
  -resend           requeue the passings the server does not have
  -force            resend even when the difference looks like a wrong answer

It exits 0 when both sides hold the same passings, and 1 otherwise.
`

// cmdReconcile is read-only unless asked otherwise.
//
// A tool somebody runs at eight in the morning because they are worried should
// not be able to make anything worse by being run, so the default is to look
// and say. -resend is the repair, and it is a separate word to type.
func cmdReconcile(ctx context.Context, args []string, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("reconcile", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	var (
		path    = fs.String("config", "", "path to the configuration file")
		window  = fs.Duration("since", 24*time.Hour, "how far back to compare")
		url     = fs.String("ids-url", "", "override where the server lists what it holds")
		timeout = fs.Duration("timeout", 30*time.Second, "how long to wait for the server")
		resend  = fs.Bool("resend", false, "requeue the passings the server does not have")
		force   = fs.Bool("force", false, "resend even when the difference looks like a wrong answer")
	)
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			fmt.Fprint(stdout, reconcileUsage)
			return 0
		}
		fmt.Fprintln(stderr, err)
		return 1
	}
	if *path == "" {
		fmt.Fprintln(stderr, "-config is required")
		return 1
	}
	if *window <= 0 {
		fmt.Fprintf(stderr, "-since %s: the window has to be positive\n", *window)
		return 1
	}

	cfg, err := config.Load(*path)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	if err := cfg.Validate(); err != nil {
		reportProblems(stderr, *path, err)
		return 1
	}

	res, err := reconcile(ctx, cfg, reconcileOptions{
		Window: *window, IDsURL: *url, Timeout: *timeout,
		Resend: *resend, Force: *force,
	})
	if err != nil {
		// The report still goes out when the comparison itself worked and only
		// the repair was refused: the numbers are what the operator needs in
		// order to decide about -force.
		if res.Mine > 0 || res.Theirs > 0 {
			report(stdout, cfg.AgentID, res)
		}
		fmt.Fprintln(stderr, err)
		return 1
	}

	report(stdout, cfg.AgentID, res)
	if !res.agreed() {
		// Non-zero, so that a script or a person running this at the end of an
		// event finds out without reading. A difference is the whole reason
		// the command exists.
		return 1
	}
	return 0
}
