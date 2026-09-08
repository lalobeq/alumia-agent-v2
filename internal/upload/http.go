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
	"time"
)

// ErrRejected means the server understood the request and refused it. Sending
// it again will be refused again, so the drain loop must not treat it as a
// transient failure — and part 4 quarantines on it.
var ErrRejected = errors.New("upload: rejected by the server")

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
	cfg    HTTPConfig
	client *http.Client
	log    *slog.Logger
}

func NewHTTPSender(cfg HTTPConfig, log *slog.Logger) (*HTTPSender, error) {
	if cfg.Endpoint == "" {
		return nil, errors.New("upload: no endpoint")
	}
	if cfg.Attempts < 1 {
		return nil, fmt.Errorf("upload: %d attempts", cfg.Attempts)
	}
	if log == nil {
		log = slog.Default()
	}
	return &HTTPSender{
		cfg: cfg,
		// A timeout per attempt rather than one shared across all of them, or
		// the first slow attempt eats the whole budget and the retries never
		// get a chance to run.
		client: &http.Client{Timeout: cfg.Timeout},
		log:    log,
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
		if errors.Is(err, ErrRejected) {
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
		return fmt.Errorf("upload: building the request: %w", err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+h.cfg.APIKey)

	resp, err := h.client.Do(req)
	if err != nil {
		// Deliberately not wrapped with the request: a URL can carry a query
		// string, and an error that quotes it is an error that could quote a
		// credential into a log file.
		return fmt.Errorf("upload: sending: %w", err)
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
		return fmt.Errorf("upload: server returned %s", resp.Status)
	default:
		return fmt.Errorf("%w: %s", ErrRejected, resp.Status)
	}
}

// pause waits before the next attempt, and stops early if the context ends.
func (h *HTTPSender) pause(ctx context.Context, attempt int) error {
	d := backoff(h.cfg.RetryMin, h.cfg.RetryMax, attempt)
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

	d := min
	for range attempt - 1 {
		d *= 2
		if d >= max {
			d = max
			break
		}
	}
	return time.Duration(rand.Int64N(int64(d)) + 1)
}
