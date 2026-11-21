package upload

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"math/rand/v2"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"
)

// ErrRejected means the server refused the request because of what was in it.
// Sending it again will be refused again, so the drain loop does not retry —
// it bisects, and quarantines the event that turns out to be the cause.
var ErrRejected = errors.New("upload: rejected by the server")

// ErrMisconfigured means the server refused the request because of who sent it
// or where it was sent, which is a different thing entirely.
//
// Splitting this out of ErrRejected is what stops quarantine eating a race. The
// drain narrows a refusal down to one event and quarantines it, and a wrong API
// key answers 401 to every request including the single-event ones — so without
// this distinction a bad credential would quarantine every passing in the
// outbox, one per pass, each one perfectly good. These are never quarantined.
// The events stay queued, which is right: nothing is lost, and the only thing
// that fixes it is a person.
var ErrMisconfigured = errors.New("upload: the server refused this agent")

// retryAfterMax caps how long a server's Retry-After can hold the sending.
//
// Honoured rather than ignored, because the passings are safe on disk and a
// server that says it is overloaded is the one most worth leaving alone. But
// not without limit: "Retry-After: 86400", from a bug or a misconfigured proxy,
// would otherwise stop the sending for a day while the race goes on.
const retryAfterMax = 10 * time.Minute

// waitRequest is a failure that came with the server asking to be left alone
// for a while, in a Retry-After header on a 429 or a 503.
type waitRequest struct {
	wait time.Duration
	err  error
}

func (w *waitRequest) Error() string { return w.err.Error() }
func (w *waitRequest) Unwrap() error { return w.err }

// ServerAskedToWait reports how long the server asked the agent to wait, if
// it did, capped at retryAfterMax. The drain uses it as the shortest it will
// wait before trying again.
func ServerAskedToWait(err error) (time.Duration, bool) {
	var w *waitRequest
	if !errors.As(err, &w) {
		return 0, false
	}
	return min(w.wait, retryAfterMax), true
}

// retryAfter reads a Retry-After header: a number of seconds, or a date.
// Anything else, or nothing, is no request at all.
//
// A number past retryAfterMax is retryAfterMax, decided before it is turned
// into a time.Duration. Multiplying first wrapped round for anything above
// 9223372036 seconds: negative, so the sender tried again at once, or as little
// as 0.29 seconds. A number too long even for an int, which Atoi reports as out
// of range rather than as not a number, is the same request and gets the same
// cap.
func retryAfter(h string, now time.Time) (time.Duration, bool) {
	if h == "" {
		return 0, false
	}
	if n, err := strconv.Atoi(h); err == nil || errors.Is(err, strconv.ErrRange) {
		if n < 0 {
			return 0, false
		}
		if n > int(retryAfterMax/time.Second) {
			return retryAfterMax, true
		}
		return time.Duration(n) * time.Second, true
	}
	if t, err := http.ParseTime(h); err == nil {
		return max(t.Sub(now), 0), true
	}
	return 0, false
}

// rejectsContent decides which refusals are about the payload.
//
// The list is an allowlist rather than "4xx except the ones I thought of",
// because the two mistakes are not equal. A content refusal wrongly treated as
// configuration stops the uploader and shouts, and somebody looks at it. A
// configuration refusal wrongly treated as content quarantines good passings.
// Anything unrecognised gets the safe one.
//
// 413 is here and it is not a mistake: halving is exactly the right response to
// a batch that is too big, and a single event the server still calls too large
// is genuinely something it will never accept.
//
// 409 is deliberately absent, and it was on this list until the server got
// written. Under content-derived identity a real conflict means the same id
// carrying different content, which is genuinely poison — but 409 is also what
// most frameworks answer to a duplicate key, and this agent re-sends by design:
// at-least-once delivery, plus the crash between sending and marking that
// nothing can close. A server that took the default would turn every re-send
// into a quarantined passing, and nobody would find out until somebody asked
// where a runner's time went. The contract says a duplicate is 200; this says
// what happens when the contract is not kept.
func rejectsContent(code int) bool {
	switch code {
	case http.StatusBadRequest,
		http.StatusRequestEntityTooLarge,
		http.StatusUnprocessableEntity:
		return true
	}
	return false
}

// excerptLimit is how much of what the server said is kept.
const excerptLimit = 256

// excerpt is what the server said, bounded, with the secrets blanked out, and
// flattened onto one line.
//
// A quarantine reason of "400 Bad Request" tells whoever finds it nothing at
// all, and the point of quarantine over dropping is that somebody can act on
// it. The bound is because the answer may be a proxy's HTML rather than a
// sentence; the flattening is because the reason ends up in a log line.
//
// The secrets are blanked because a server or a proxy whose error page repeats
// the request back repeats them with it, and the reason is kept on disk,
// logged, and shown on the status page, which can be posted to another host.
// They are the ones secretsOf lists. The text is read the longest secret's
// length past the bound and blanked before the cut: cut first, a secret that
// began just inside the bound left its start behind, and the start of a secret
// is part of it.
func excerpt(r io.Reader, secrets []string) string {
	longest := 0
	for _, secret := range secrets {
		longest = max(longest, len(secret))
	}
	b, err := io.ReadAll(io.LimitReader(r, int64(excerptLimit+longest)))
	if err != nil || len(b) == 0 {
		return ""
	}
	s := string(b)
	for _, secret := range secrets {
		if secret != "" {
			s = strings.ReplaceAll(s, secret, "[redacted]")
		}
	}
	if len(s) > excerptLimit {
		s = s[:excerptLimit]
	}
	return strings.Join(strings.Fields(s), " ")
}

// secretsOf is what excerpt blanks out: the API key, and the endpoint's query
// string, which can carry a token. The query both as the request carried it,
// which is what a repeated request line shows, and decoded, which is what a
// server that lists the parameters it did not expect shows. Found by the
// verifier on 21 Nov 2026: only the key was blanked, and a token in the query
// reached the status page and the health ping.
//
// Not the password in the endpoint's user part: the request never carries it,
// because Go sends it only when no Authorization header is set, and this one
// always is. Not each parameter's value on its own either: a short one, a
// version number say, would blank every place that number appears.
func secretsOf(key string, endpoint *url.URL) []string {
	secrets := []string{key}
	if q := endpoint.RawQuery; q != "" {
		secrets = append(secrets, q)
		if decoded, err := url.QueryUnescape(q); err == nil && decoded != q {
			secrets = append(secrets, decoded)
		}
	}
	return secrets
}

// HTTPConfig is what the sender needs. main maps config.Upload onto it, which
// is the one place the API key is revealed.
type HTTPConfig struct {
	Endpoint string
	APIKey   string
	Timeout  time.Duration
	Attempts int
	RetryMin time.Duration
	RetryMax time.Duration
}

// HTTPSender posts payloads to the server.
type HTTPSender struct {
	cfg     HTTPConfig
	secrets []string // what excerpt blanks out; see secretsOf
	client  *http.Client
	log     *slog.Logger

	// sleep is how pause waits: for d, or until ctx ends, whichever is first.
	// It is a field so a test can record the waits instead of timing them.
	// Timing them is what made the old test flaky: the waits are random, from
	// a millisecond down to almost nothing, so "the send took at least 1 ms"
	// failed about one run in twenty, and on Windows, where connecting to a
	// closed port is slow, it passed whether or not anything paused.
	sleep func(ctx context.Context, d time.Duration) error
}

// NewHTTPSender builds the sender, and refuses what cannot work rather than
// run it, as New does. config.Validate refuses all of it first; this is for any
// caller that does not come through it.
//
// A timeout of zero or less is no timeout at all to http.Client, so one server
// that took the connection and never answered stopped the drain until a
// restart. An endpoint that can never be requested failed every attempt as a
// network error, retried for ever, and was never reported as the
// configuration mistake it is. The refusal does not quote the endpoint, which
// can carry a token in its query string.
func NewHTTPSender(cfg HTTPConfig, log *slog.Logger) (*HTTPSender, error) {
	if cfg.Endpoint == "" {
		return nil, errors.New("upload: no endpoint")
	}
	u, err := url.Parse(cfg.Endpoint)
	if err != nil {
		return nil, fmt.Errorf("upload: the endpoint is not a URL: %w", withoutURL(err))
	}
	if (u.Scheme != "https" && u.Scheme != "http") || u.Host == "" {
		return nil, errors.New("upload: the endpoint must be an http or https URL with a host")
	}
	if cfg.Timeout <= 0 {
		return nil, fmt.Errorf("upload: a timeout of %s is no timeout at all", cfg.Timeout)
	}
	if cfg.Attempts < 1 {
		return nil, fmt.Errorf("upload: %d attempts", cfg.Attempts)
	}
	if log == nil {
		log = slog.Default()
	}
	return &HTTPSender{
		sleep:   sleepUntil,
		cfg:     cfg,
		secrets: secretsOf(cfg.APIKey, u),
		client: &http.Client{
			// A timeout per attempt rather than one shared across all of them,
			// or the first slow attempt eats the whole budget and the retries
			// never get a chance to run.
			Timeout: cfg.Timeout,

			// No redirect is followed. Go would follow a 301, 302 or 303 with
			// a GET carrying no body, and a 307 or 308 with the POST again,
			// elsewhere; either way the answer that decided "delivered" came
			// from something other than the configured endpoint. A sign-in
			// gateway that redirects a bad credential to a login page answering
			// 200 marked a whole race delivered that the server never saw. And
			// Go copies the Authorization header to a redirect on the same host
			// whatever the scheme, so an https endpoint redirecting to http
			// sent the API key in plain text, past the config check that
			// refuses an http endpoint. The 3xx comes back as it is, and attempt
			// reports it as something for a person to fix.
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return http.ErrUseLastResponse
			},
		},
		log: log,
	}, nil
}

// Send posts one payload, retrying transient failures.
//
// It gives up after a bounded number of attempts rather than trying for ever,
// and that is safe precisely because there is a durable outbox behind it.
// Nothing is marked delivered, so the events stay queued and the drain loop
// tries again later — the outbox is the outer retry loop, and a better one,
// because it survives a restart and a retry loop does not. Retrying for ever
// inside here would instead leave the drain stuck and unable to answer a
// shutdown.
func (h *HTTPSender) Send(ctx context.Context, p Payload) error {
	body, err := json.Marshal(p)
	if err != nil {
		return fmt.Errorf("upload: encoding %d events: %w", len(p.Events), err)
	}

	var last error
	for attempt := 1; attempt <= h.cfg.Attempts; attempt++ {
		err := h.attempt(ctx, body)
		if err == nil {
			return nil
		}
		// A refusal is not a failure to be waited out. The request is wrong and
		// will be wrong on the thousandth attempt too; retrying a 401 for ever
		// is how nobody ever finds out the API key is bad.
		if errors.Is(err, ErrRejected) || errors.Is(err, ErrMisconfigured) {
			return err
		}
		// Nor is a server that has said how long to leave it alone. Trying
		// again a second later is exactly what it asked not to happen; the
		// drain waits it out instead, before the next pass.
		if _, asked := ServerAskedToWait(err); asked {
			return err
		}
		last = err

		if attempt == h.cfg.Attempts {
			break
		}
		if err := h.pause(ctx, attempt); err != nil {
			return err
		}
		h.log.Debug("retrying an upload", "attempt", attempt+1, "of", h.cfg.Attempts, "err", last)
	}
	return fmt.Errorf("upload: %d attempts: %w", h.cfg.Attempts, last)
}

func (h *HTTPSender) attempt(ctx context.Context, body []byte) error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, h.cfg.Endpoint, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("upload: building the request: %w", withoutURL(err))
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+h.cfg.APIKey)

	resp, err := h.client.Do(req)
	if err != nil {
		return fmt.Errorf("upload: sending: %w", withoutURL(err))
	}
	// Drained before closing so the connection can be reused. Without this
	// every batch pays a new TCP handshake and a new TLS handshake, which on a
	// venue's uplink is the difference between keeping up and not.
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<20))
		resp.Body.Close()
	}()

	switch {
	case resp.StatusCode >= 200 && resp.StatusCode < 300:
		return nil
	case resp.StatusCode == http.StatusTooManyRequests, resp.StatusCode >= 500:
		// The server is having a moment. These pass.
		err := fmt.Errorf("upload: server returned %s", resp.Status)
		if resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode == http.StatusServiceUnavailable {
			if d, ok := retryAfter(resp.Header.Get("Retry-After"), time.Now()); ok && d > 0 {
				return &waitRequest{wait: d, err: fmt.Errorf("%w, asking to wait %s", err, d)}
			}
		}
		return err
	case resp.StatusCode >= 300 && resp.StatusCode < 400:
		// Not delivered, and not a refusal of the data either, which would
		// quarantine passings that are perfectly good: the agent is pointed
		// at the wrong place, which is a configuration for a person to fix.
		return fmt.Errorf("%w: %s, pointing to %s; redirects are not followed, so set "+
			"upload.endpoint to where the server is", ErrMisconfigured, resp.Status, redirectTarget(resp))
	case rejectsContent(resp.StatusCode):
		if d := excerpt(resp.Body, h.secrets); d != "" {
			return fmt.Errorf("%w: %s: %s", ErrRejected, resp.Status, d)
		}
		return fmt.Errorf("%w: %s", ErrRejected, resp.Status)
	default:
		return fmt.Errorf("%w: %s", ErrMisconfigured, resp.Status)
	}
}

// withoutURL drops the address from an error the HTTP client returns.
//
// The client's *url.Error quotes the whole endpoint. Go masks a password in it
// but not the query string, so an endpoint ending ?token=… put the token in
// the error, and the error becomes the status page's upload_error, which can
// be posted to another host. A comment here said the request was deliberately
// left out of the error, and it was not: the client had put it in. What went
// wrong stays, as the operation and its reason; the endpoint is in the
// configuration anyway.
func withoutURL(err error) error {
	var ue *url.Error
	if errors.As(err, &ue) {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}

// redirectTarget says where a redirect pointed, for the error a person reads.
//
// Without its query string, its user name and password, or its fragment: the
// error reaches the log and the status page, which can be posted to another
// host, and a login page's address can carry a token in any of those.
func redirectTarget(resp *http.Response) string {
	u, err := resp.Location()
	if err != nil {
		return "no address it gave"
	}
	u.User, u.RawQuery, u.Fragment = nil, "", ""
	return u.String()
}

// pause waits before the next attempt, and stops early if the context ends.
func (h *HTTPSender) pause(ctx context.Context, attempt int) error {
	return h.sleep(ctx, backoff(h.cfg.RetryMin, h.cfg.RetryMax, attempt))
}

// sleepUntil waits for d, or until ctx ends, whichever comes first.
func sleepUntil(ctx context.Context, d time.Duration) error {
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-t.C:
		return nil
	case <-ctx.Done():
		// The same trap as the accept loop and the read watchdog: a shutdown
		// must not have to sit out a delay that has grown to the maximum.
		return ctx.Err()
	}
}

// backoff doubles with each attempt, is capped, and is then jittered across the
// whole interval.
//
// The jitter is the part that matters and it is not decoration. A venue whose
// uplink drops has every agent behind it fail at the same instant, and without
// jitter they all retry at the same instant too — turning one brief outage into
// a second, self-inflicted one at exactly the moment the link comes back. Full
// jitter, spreading uniformly over [0, d), decorrelates them completely; half
// of it in expectation is a price worth paying for that.
func backoff(min, max time.Duration, attempt int) time.Duration {
	if min <= 0 {
		min = 100 * time.Millisecond
	}
	if max < min {
		max = min
	}

	// Compared before doubling, not after: a d past half of a max near the top
	// of a time.Duration's range overflowed when doubled, went negative, and
	// made rand.Int64N panic.
	d := min
	for range attempt - 1 {
		if d > max/2 {
			d = max
			break
		}
		d *= 2
	}
	return time.Duration(rand.Int64N(int64(d)) + 1)
}
