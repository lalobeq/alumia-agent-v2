# alumia-relay-agent

A single Go binary that runs on the timing PC at a race venue. MYLAPS Timing & Scoring
connects to it over TCP and pushes passings; the agent writes each one to a local outbox on
disk, acknowledges it, and forwards it to a web server over HTTPS.

**The one rule:** nothing is acknowledged before it is on disk, and nothing is sent from
anywhere but the disk. A passing cannot be asked for again — the runner has already gone past.

- Module `github.com/lalobeq/alumia-agent-v2`, Go 1.26. Four direct dependencies:
  `BurntSushi/toml`, `modernc.org/sqlite` (pure Go, so `make cross` stays one command),
  `natefinch/lumberjack.v2` for log rotation, and `golang.org/x/sys` for the Windows service.
- **Ships to windows/amd64. Developed on macOS.** A green build here is evidence about the
  compiler, not about Windows.

## Working agreement

- **Commands run without asking, auto mode included.** Builds, tests, formatters, vet, and
  anything else that only reads or only writes inside the working tree: run them, and report
  what came back rather than asking first. Ask anyway before anything destructive or hard to
  undo. Git is the exception, below.
- **Git only on request**, for the named change. The message is not shown for approval first:
  commit, then say what was committed. Never on your own initiative — not when a gate passes,
  not to save progress before something risky.
- **Take from the reference** (`~/Documents/alumia_reference`) freely, but say when a design came
  from it, and say where you are deliberately differing and why.
- **Review your own work as harshly as a colleague's.** Correctness, then failure modes, then
  clarity. No opening praise; nothing is called done until it is.
- **Put real design forks to the author before taking them** — your recommendation and the
  trade-off, not a survey of the options.

The two documentation directories below are yours to write and keep current as part of the work.

## Documentation duties

Two documents, deliberately separate. Both are plain static HTML with no build step; the nav is
duplicated across pages on purpose so they open straight from the filesystem.

- **`docs/plan/`** — chronological. Phases and gates, decisions with the failure each defends
  against and a date, open questions, and a dated log. Answers *how did we get here*. Update the
  current-part marker and progress counts as parts land; move an open question into Decisions
  when it is settled, with its reasoning.
- **`docs/wiki/`** — structural. What the program is right now and how the parts fit. Answers
  *what am I looking at*. `index.html`, `architecture.html`, `codemap.html`, `glossary.html`, and
  one `pkg-<name>.html` per package.

Keeping the wiki current is part of finishing a piece of work, not a separate task:

- A package gets its page when it gets its **first real code**, not before.
- **Tag every claim about unwritten code** `<span class="tag planned">`. A wiki describing a
  program that does not exist is worse than no wiki.
- **Copy signatures, don't paraphrase them.** A signature that disagrees with the source is a bug
  in the page.
- Record what a package still **lacks** — the gaps in validation, the missing tests — not just
  what it has.
- New page ⇒ add it to the `<nav class="site">` block on every existing page.

When a decision changes how the program works, the plan keeps the reasoning and the date; the
wiki keeps the resulting behaviour.

## Layout

```
cmd/alumia-relay-agent/          the agent: run, validate, reconcile and service; the relay's
                                 assembly, the log file, the status page, the health ping
internal/config/                 types, Defaults, Load, Validate, Secret, Redacted
internal/protocol/               the MYLAPS V2 wire format, both directions, no I/O
internal/listener/               sockets, the read loop, the idle watchdog, the acks
internal/store/                  the durable outbox — SQLite, WAL, synchronous FULL
internal/upload/                 the drain: claim, send, split a refused batch, quarantine, hold; the HTTP sender
cmd/devserver/                   test tool: a strict stand-in for the web server — loopback only
cmd/fakefeed/                    test tool: plays Timing & Scoring at the agent, a scripted race
cmd/controlledfakefeed/          test tool: fakefeed one message per keypress — a copy; fakefeed is authoritative
cmd/demoserver/                  demo tool: a forgiving stand-in web server, for showing the agent to a client
.github/workflows/ci.yml         make check; the .exe run on Windows; the service; the tests on Windows
Makefile                         the checks, and exactly what CI runs
alumia.example.toml              example config — deliberately incomplete
docs/plan/ docs/wiki/            the two documents above
docs/mylaps-docs/                vendor PDFs — git-ignored, vendor material
.claude/agents/verifier.md       the verifying agent: tries to prove code wrong, and only reports
```

Vendor PDFs do not extract as text — `pdftotext` silently omits most of the document. Render
pages as images instead; see `docs/mylaps-docs/README.md`.

## Commands

Run these without asking; see the working agreement above.

```
make check                        fmt, vet, tidy, test -race, windows cross-compile
make fmt vet tidy test cross      one check at a time
make build                        bin/alumia-relay-agent, for this machine
make cross                        bin/alumia-relay-agent.exe — proves it builds, nothing more
make test-windows                 every package's tests, no -race — what CI runs on Windows
make cover                        coverage, per package
make help                         the list
```

The Makefile is the single definition of what the checks are; CI invokes these targets rather
than repeating them, so the two cannot drift apart. Note that `gofmt -l .` is wrapped rather
than run directly: it exits 0 even when it lists files, so its output is the result and its
exit status carries nothing.
