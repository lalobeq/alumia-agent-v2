package main

import (
	"log/slog"
	"net/http"
	"sync/atomic"
)

// outage is the presenter's control: it makes this server stop working, on
// purpose, in front of an audience.
//
// It exists because the most persuasive thing the relay agent does cannot be
// shown by a working system. A page filling up with passings proves the happy
// path; what the client is buying is what happens when the venue's internet
// drops in the middle of a race. Nothing said from a slide makes that case as
// well as watching the agent go HOLDING, watching the page stop moving, and
// watching every held passing arrive intact when the connection returns.
type outage struct {
	on  atomic.Bool
	log *slog.Logger
}

// hijack ends the request if an outage is running, and reports whether it did.
//
// It hijacks rather than refusing politely, and the difference matters. A 503
// with a JSON body is a *working* server saying no: the agent would read it,
// log a clean refusal, and back off — a tidy conversation between two healthy
// programs. That is not what a venue's internet failing looks like. What it
// looks like is a connection that goes nowhere, which is what
// http.ErrAbortHandler produces: the response is dropped with no status line
// at all, and the agent sees the transport error it would really see.
//
// Demonstrating the wrong failure would be worse than demonstrating none. The
// audience would be shown a graceful degradation path that the real event will
// never take.
func (o *outage) hijack(w http.ResponseWriter) bool {
	if !o.on.Load() {
		return false
	}
	panic(http.ErrAbortHandler)
}

func (o *outage) set(on bool) {
	if o.on.Swap(on) == on {
		return
	}
	if on {
		o.log.Warn("presenter: the server is now unreachable")
	} else {
		o.log.Warn("presenter: the server is answering again")
	}
}

func (o *outage) active() bool { return o.on.Load() }

// control is the presenter's page, deliberately not linked from anywhere.
//
// Not a button on the results page: a client reading the screen must not find
// a control that breaks the demonstration, and must not be told that the
// outage was staged unless the presenter chooses to say so. A second window on
// a second screen, or a phone, is how this gets used.
func (o *outage) control(w http.ResponseWriter, r *http.Request) {
	if r.Method == http.MethodPost {
		o.set(r.FormValue("state") == "down")
		http.Redirect(w, r, r.URL.Path, http.StatusSeeOther)
		return
	}
	state, next, label := "answering", "down", "Cut the connection"
	if o.active() {
		state, next, label = "unreachable", "up", "Restore the connection"
	}
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	_, _ = w.Write([]byte(`<!doctype html><meta charset="utf-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>Presenter</title>
<style>
 body{font:16px/1.5 -apple-system,Segoe UI,sans-serif;background:#161513;color:#eceae5;
      display:grid;place-items:center;height:100vh;margin:0;text-align:center}
 .s{font-size:.8rem;letter-spacing:.1em;text-transform:uppercase;color:#837e74}
 h1{font-size:1.6rem;margin:.4rem 0 1.6rem;font-weight:600}
 button{font:inherit;padding:.9rem 1.6rem;border-radius:8px;border:1px solid #33302a;
        background:#1e1d1a;color:#eceae5;cursor:pointer}
 button:hover{border-color:#d98a52;color:#d98a52}
</style>
<div>
 <p class="s">the server is</p>
 <h1>` + state + `</h1>
 <form method="post"><input type="hidden" name="state" value="` + next + `">
 <button>` + label + `</button></form>
</div>`))
}
