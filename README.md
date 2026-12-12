# alumia-relay-agent

A small program that runs on the timing PC at a race. It takes the passings that MYLAPS
Timing & Scoring records, saves each one to the PC's disk, and sends them on to a web server
over HTTPS (the encrypted kind of web request).

A *passing* is one chip read: one runner crossing one timing mat. Timing & Scoring connects to
the agent over the venue's network and sends passings as they happen. The agent replies to each
one with an *acknowledgement*, which tells Timing & Scoring that it can forget the passing. From
then on, the agent alone is responsible for getting it to the server.

It is one Go executable with no installer, built for Windows (64-bit), and it runs either in a
command prompt or as a Windows service.

## The one rule

> **Nothing is acknowledged before it is on disk, and nothing is sent from anywhere but the
> disk.**

A passing cannot be asked for again: the runner has already gone past. So the agent saves each
passing to a file on disk, the *outbox*, before it acknowledges it, and the part that talks to
the server reads only from that file. A power cut, a crash, or a dead internet link in the
middle of a race does not lose a passing. The passings wait in the outbox and are sent when the
link comes back.

```
 MYLAPS Timing & Scoring          alumia-relay-agent                         web server
 ───────────────────────          ──────────────────                         ──────────

        passing  ───────────────►  1. read the message
                                   2. write it to the outbox on disk
        ◄──────── acknowledgement  3. only then, acknowledge it

                                   4. read from the outbox, send in batches ──HTTPS──►
                                      try again until the server accepts them
```

The same passing can reach the server more than once, for example after a reconnect. Each
passing gets an id that is worked out from its own contents, so a repeat has the same id and the
server keeps one copy.

## What it does

- **Listens** for one or more Timing & Scoring exporters, each on a port you choose. (The
  exporter is the part of Timing & Scoring that sends data out.) The exporter connects to the
  agent, not the other way round.
- **Reads** the MYLAPS "V2" message format, including messages that arrive split or joined
  together. A record it cannot read is kept on the timing PC as it arrived, and is not sent.
- **Stores** every passing in a SQLite database (a database kept in one file), and waits until the write is safely on the
  disk before it acknowledges the passing.
- **Sends** passings to the server in batches of up to 200. When the server or the network
  fails, it waits and tries again, with longer waits while the failures continue. When the
  server refuses a batch because of the data in it, the agent splits the batch to find the one
  passing at fault, sets that one aside, and sends the rest.
- **Shows its state** on a small web page. By default, only the timing PC itself can open it.
  The page shows one word:

  | Word | Meaning |
  | --- | --- |
  | **OK** | Everything that should be moving is moving. |
  | **HOLDING** | Passings are saved but not sent. They are safe on this PC, and the race is not affected. Find out why the server cannot be reached. |
  | **SILENT** | Passings arrived before, but none for five minutes. The agent is fine; check Timing & Scoring. |
  | **FAILING** | Passings are arriving but cannot be saved. Act now. |

- **Can report its state** to the server too, on a timer, if you configure a URL for it.
- **Checks the result after the race:** `reconcile` compares the passings this PC holds with the
  passings the server holds, one by one by id, not only by count.

## Status

All seven phases of the [build plan](docs/plan/index.html) are complete. Each phase ended at a
gate: a test that had to pass before the next phase started. The tests include:

- every worked example in the MYLAPS manual;
- a crash test that kills the program in the middle of a write;
- the three real programs run against each other while the test breaks both ends of the
  connection;
- two four-hour runs that break the connection and kill the agent at random, then check that
  the server has every passing.

CI (the checks GitHub runs on every push) builds the `.exe` and runs it on a Windows machine,
both in a command prompt and as an installed Windows service. It also runs every package's tests
on Windows.

What has not happened yet:

- It has met the real Timing & Scoring only on a test laptop (first on 25 Sep 2026), not at a race.
- It has not yet sent data to the real Alumia server. Every server it has talked to is in this
  repository.
- It is not yet in use at any venue.

## Try it on one computer

This runs a pretend race on your own machine. You need [Go 1.26](https://go.dev/dl/) and `make`.

```sh
make build harness
export ALUMIA_UPLOAD_API_KEY=demo
```

Then, each in its own terminal, with the same variable exported:

```sh
# 1. A stand-in web server that shows a live results page
bin/demoserver -race "Test Marathon"

# 2. The agent
bin/alumia-relay-agent run -config demo/alumia.toml

# 3. A pretend Timing & Scoring that plays a race: 400 runners over 5 minutes
bin/fakefeed -addr 127.0.0.1:3097 -runners 400 -length 5m \
             -mats START,5KM,10KM,HALF,30KM,FINISH
```

| Page | Address |
| --- | --- |
| Results, as the public would see them | http://127.0.0.1:8099/ |
| The agent's status page | http://127.0.0.1:8090/ |
| Cut and restore the server's connection | http://127.0.0.1:8099/control |

Cut the connection in the middle of the race. Within about twenty seconds the status page
changes to HOLDING, and the passings collect in the outbox. Restore the connection, and they all arrive. When the race has
finished, check that nothing is missing:

```sh
bin/alumia-relay-agent reconcile -config demo/alumia.toml
```

The demo writes `outbox.db` and `relay.log` next to `demo/alumia.toml`. Delete them to start a
new race. If you keep them, the agent continues from where it stopped.

## Install it at a venue

Build the Windows executable on any machine:

```sh
make cross        # writes bin/alumia-relay-agent.exe
```

Then, on the timing PC, in an Administrator command prompt:

```bat
alumia-relay-agent validate -config C:\Alumia\alumia.toml
alumia-relay-agent service install -config C:\Alumia\alumia.toml
alumia-relay-agent service start
```

Then open http://127.0.0.1:8090/ on that PC and look for **OK**.

Start your configuration from [`alumia.example.toml`](alumia.example.toml). It explains every
setting, and it does not pass `validate` until you have filled in the values only you know:
a name for this agent, the server's address, and the API key. Also make sure that each
`[[source]]` listens on the port that Timing & Scoring sends to. `validate` lists every problem
at once.

The API key normally comes from the `ALUMIA_UPLOAD_API_KEY` environment variable, so that it is
not in a file that gets copied around. A Windows service cannot see that variable, so for a
service, put the key in the config file and let only administrators read the file.

The full procedure, with the firewall rule, file permissions, and what to do when the page does
not say OK, is in the Windows setup guide: [`docs/wiki/windows-setup.html`](docs/wiki/windows-setup.html).

## Commands

```
alumia-relay-agent run       -config <file>   run in this window until Ctrl+C
alumia-relay-agent validate  -config <file>   check a config file and print what the agent will use
alumia-relay-agent reconcile -config <file>   compare this PC's passings with the server's
alumia-relay-agent service install -config <file>
alumia-relay-agent service start | stop | status | remove
```

`-config` is always required. The program never looks for a config file in a default location,
so an error always names the exact path it tried.

## For the server team

What the agent sends, what each HTTP status code makes it do, and what the server must do in
return (keep one copy per id, answer a repeat with success, and give the list of ids for
`reconcile`) is in the server contract:
[English](docs/wiki/server-contract.html) · [Español](docs/wiki/server-contract-es.html).

## Development

```sh
make check        # what CI runs: formatting, go vet, go.mod up to date, all tests with
                  # Go's race detector, the crash-test check, and the Windows build
make test-windows # every package's tests, as CI runs them on Windows
make drill        # run the real programs against each other and break them
make soak SOAKTIME=4h   # the same, for hours, with faults at random
make fuzz         # feed the message reader random input, looking for crashes
make help         # everything else
```

The race detector is a Go tool that catches two parts of the program changing the same data at
the same time.

The Makefile is the only definition of the checks. CI runs these same targets rather than its
own copy of them, so the two cannot drift apart. The project is developed on macOS and ships to
Windows, so a build that succeeds on a Mac proves only that the code compiles for Windows, not
that it runs there. The Windows jobs in CI are what show that.

Four direct dependencies: [`BurntSushi/toml`](https://github.com/BurntSushi/toml),
[`modernc.org/sqlite`](https://pkg.go.dev/modernc.org/sqlite) (written in pure Go, so the Windows
build needs no C compiler), [`natefinch/lumberjack`](https://github.com/natefinch/lumberjack)
for log rotation, and [`golang.org/x/sys`](https://pkg.go.dev/golang.org/x/sys) for the Windows
service.

### Layout

```
cmd/alumia-relay-agent/   the agent: its commands, status page, health report, log file, service
internal/config/          reads and checks the config file
internal/protocol/        the MYLAPS V2 message format, both directions; no network code
internal/listener/        accepts Timing & Scoring's connections, reads messages, sends acknowledgements
internal/store/           the outbox on disk (SQLite)
internal/upload/          sends from the outbox to the server: batches, retries, refused passings

cmd/devserver/            test tool: a strict stand-in for the web server
cmd/demoserver/           demo tool: a forgiving stand-in web server with a live results page
cmd/fakefeed/             test tool: plays Timing & Scoring at the agent, a scripted race
cmd/controlledfakefeed/   test tool: the same race, one message per key press
drills/                   tests that run the real programs against each other
demo/                     configs and scripts for demonstrations
```

## Documentation

Two sets of plain HTML pages. GitHub shows them as source code, so clone the repository and
open them in a browser.

- **[`docs/wiki/`](docs/wiki/index.html)**: what the program is now. Start with the architecture
  page and the reading guide, which goes through all the code in the order a passing travels
  through it. There is one page per package, plus guides for installing, debugging, and showing
  the agent to a client.
- **[`docs/plan/`](docs/plan/index.html)**: how it got here. The phases and their gates, every
  design decision with the date and the failure it prevents, open questions, and a dated log.
