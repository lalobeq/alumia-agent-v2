package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strings"
	"time"
)

// pingTimeout bounds one attempt.
//
// Short on purpose, and shorter than any sensible interval. A health ping that
// outlives the gap to the next one is a queue forming behind a diagnostic, and
// the thing being diagnosed is the program it is forming inside.
const pingTimeout = 10 * time.Second

// pinger tells the server what the local page says, so a website can say it
// without anybody being in the room.
type pinger struct {
	endpoint string
	key      string // empty means send no credential; see sameHost
	interval time.Duration
	client   *http.Client
	h        *health
	agentID  string
	log      *slog.Logger
}

// newPinger returns nil when the ping is switched off, which is the default.
//
// The credential is the one the agent has for uploading passings, and it is
// sent only when the health endpoint is on the same host as the upload one.
// status.endpoint is a URL somebody types, and a bearer token that can upload
// passings as this venue should not travel to a host because a URL was pasted
// from the wrong place: a configuration mistake ought to cost a failed ping,
// not a leaked key.
//
// Which way it went is logged at startup, because a rule nobody is told about
// is a rule that looks like a bug the first time a health endpoint answers 401.
func newPinger(cfg statusPingConfig, h *health, log *slog.Logger) *pinger {
	if cfg.Endpoint == "" {
		return nil
	}

	key := ""
	if sameHost(cfg.Endpoint, cfg.UploadEndpoint) {
		key = cfg.APIKey
		log.Info("health ping enabled", "endpoint", redactURL(cfg.Endpoint),
			"interval", cfg.Interval, "authenticated", true)
	} else {
		log.Warn("health ping enabled without a credential: status.endpoint is not on the "+
			"same host as upload.endpoint, and the upload key is not sent elsewhere",
			"endpoint", redactURL(cfg.Endpoint), "interval", cfg.Interval)
	}

	return &pinger{
		endpoint: cfg.Endpoint,
		key:      key,
		interval: cfg.Interval,
		client:   noRedirects(pingTimeout),
		h:        h,
		agentID:  cfg.AgentID,
		log:      log,
	}
}

type statusPingConfig struct {
	Endpoint       string
	UploadEndpoint string
	APIKey         string
	AgentID        string
	Interval       time.Duration
}

// Run pings until ctx ends. A nil pinger is one that is switched off, and
// running it is a no-op rather than a special case at the call site.
func (p *pinger) Run(ctx context.Context) {
	if p == nil {
		return
	}

	t := time.NewTicker(p.interval)
	defer t.Stop()

	// One immediately, so the website knows the agent is up without waiting a
	// whole interval — which at a race is the interval that matters most,
	// because it is the one somebody is watching before the start.
	p.send(ctx)

	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
			p.send(ctx)
		}
	}
}

// send makes one attempt and never retries.
//
// The next tick is the retry, and it is a better one: retrying inside here
// would stack attempts behind a server that is slow rather than down, which is
// the failure this is supposed to be reporting.
//
// Nothing it learns reaches the local page. The likeliest reason a ping fails
// is that the network to the server is down — which is exactly what makes
// HOLDING true — and an agent whose health got worse because its health report
// failed would be reporting on its own reporting.
func (p *pinger) send(ctx context.Context) {
	// The same reading the page shows, marshalled once. Computing it separately
	// would be a second answer to one question, and nobody would know which to
	// believe.
	body, err := json.Marshal(p.h.view(p.agentID, time.Now()))
	if err != nil {
		p.log.Error("health ping: encoding", "err", err)
		return
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.endpoint, bytes.NewReader(body))
	if err != nil {
		p.log.Error("health ping: building the request", "err", err)
		return
	}
	req.Header.Set("Content-Type", "application/json")
	if p.key != "" {
		req.Header.Set("Authorization", "Bearer "+p.key)
	}

	resp, err := p.client.Do(req)
	if err != nil {
		// Debug, not Warn. A venue with bad internet would otherwise fill its
		// log with the fact that its internet is bad, drowning the lines that
		// say a passing could not be stored.
		p.log.Debug("health ping failed", "err", withoutURL(err))
		return
	}
	defer func() {
		io.Copy(io.Discard, io.LimitReader(resp.Body, 4<<10))
		resp.Body.Close()
	}()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		p.log.Debug("health ping refused", "status", resp.Status)
	}
}

// sameHost reports whether two URLs name one service: the same scheme, the
// same host name in any case, and the same port, counting the one the scheme
// implies when none is written.
//
// Host and port, not just host: a health endpoint on a different port of the
// same machine is a different service, and may well be run by somebody else.
// The implied port is a port: compared as text, http://localhost and
// https://localhost were one service, and the key went to port 80 in plain
// text. Found by the verifier on 20 Nov 2026. A host written two ways, a name
// and its address say, still counts as two, which fails safe: a ping without
// the key, or a reconcile refused.
func sameHost(a, b string) bool {
	ua, err := url.Parse(a)
	if err != nil || ua.Host == "" {
		return false
	}
	ub, err := url.Parse(b)
	if err != nil {
		return false
	}
	return ua.Scheme == ub.Scheme &&
		strings.EqualFold(ua.Hostname(), ub.Hostname()) &&
		portOf(ua) == portOf(ub)
}

// portOf is the port a URL reaches, written or implied by its scheme.
func portOf(u *url.URL) string {
	if p := u.Port(); p != "" {
		return p
	}
	switch u.Scheme {
	case "https":
		return "443"
	case "http":
		return "80"
	}
	return ""
}

// noRedirects is an HTTP client for a request that carries the upload key.
//
// It follows no redirect, for the reason the uploader's client does not: Go
// copies the Authorization header to a redirect whenever the host name
// matches, whatever the port or the scheme, so an https address redirecting to
// plain http on the same host sent the key in plain text, past the config
// check that refuses an http endpoint. The ping and reconcile followed them
// until 20 Nov 2026, when the verifier sent the key that way. A 3xx comes back
// as the answer, and the caller reports it.
func noRedirects(timeout time.Duration) *http.Client {
	return &http.Client{
		Timeout: timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// withoutURL keeps a request's address out of its error. client.Do returns a
// *url.Error, whose text quotes the whole URL, query string included, and a
// URL somebody pasted may carry a token there. What went wrong stays, as the
// operation and its reason. internal/upload has the same function for its own
// errors; neither package can use the other's.
func withoutURL(err error) error {
	if ue, ok := errors.AsType[*url.Error](err); ok {
		return fmt.Errorf("%s: %w", ue.Op, ue.Err)
	}
	return err
}

// redactURL rebuilds a URL from the three parts worth logging, and drops
// everything else.
//
// A URL somebody pasted may carry a token in its query, and this one is logged
// at startup by design — the uploader takes the same care in its errors, for
// the same reason. It is written as a rebuild rather than as a redaction
// because the two look alike and only one of them is safe: an earlier version
// also set RawQuery to an ellipsis, which did nothing at all, since the format
// below never included it. Falsifying that line changed no behaviour and no
// test, which is how it was found. Anything not named here does not appear.
func redactURL(raw string) string {
	u, err := url.Parse(raw)
	if err != nil {
		return "(unparseable)"
	}
	return fmt.Sprintf("%s://%s%s", u.Scheme, u.Host, u.Path)
}
