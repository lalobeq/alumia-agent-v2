# alumia-relay-agent

A single Go binary that runs on the timing PC at a race venue. MYLAPS Timing & Scoring
connects to it over TCP and pushes passings; the agent writes each one to a local outbox on
disk, acknowledges it, and forwards it to a web server over HTTPS.

**The one rule:** nothing is acknowledged before it is on disk, and nothing is sent from
anywhere but the disk. A passing cannot be asked for again — the runner has already gone past.

- Module `github.com/lalobeq/alumia-agent-v2`, Go 1.26. One dependency: `BurntSushi/toml`.
- **Ships to windows/amd64. Developed on macOS.** A green build here is evidence about the
  compiler, not about Windows.

## Working agreement — read `mentor-prompt.md` before writing anything

This is a learning project. The agreement there governs; the essentials:

- **The author writes every line of the program.** Do not write, edit or create Go files, the
  Makefile, CI config, `.gitignore`, the example config, or test fixtures. Hand over one part at
  a time, why before what, and wait between parts.
- **Explain the trap before the code**, not after it. The list of traps is in `mentor-prompt.md`.
- **Never paste the reference implementation** (`~/Documents/alumia_reference`). Read it; don't
  reproduce it.
- **Don't run commands and don't touch git.** Hand over the exact invocation; the author runs it
  and reports back.
- **Review properly.** Correctness, then failure modes, then clarity. No opening praise.
- When stuck on *design or debugging*, escalate slowly — question, then concept, then the shape
  in prose. "How is this written in Go" is not on that ladder; just answer it.

Exception: the two documentation directories below are the assistant's to write and keep current.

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
cmd/alumia-relay-agent/main.go   run and validate subcommands, flags, exit codes
internal/config/config.go        types, Defaults, Load, Validate, Secret, Redacted
internal/config/config_test.go   tests for everything above
docs/plan/ docs/wiki/            the two documents above
docs/mylaps-docs/                vendor PDFs — git-ignored, vendor material
```

Vendor PDFs do not extract as text — `pdftotext` silently omits most of the document. Render
pages as images instead; see `docs/mylaps-docs/README.md`.

## Commands (hand these over, don't run them)

```
go build -o bin/alumia-relay-agent ./cmd/alumia-relay-agent
go vet ./...
go test -race ./...
GOOS=windows GOARCH=amd64 go build -o bin/alumia-relay-agent.exe ./cmd/alumia-relay-agent
```

There is no Makefile yet — it is a Phase 0 part, and it will define exactly what CI runs.
