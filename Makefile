# Every check this project runs is defined here, and the CI job invokes these
# targets rather than repeating their contents. Two lists that can drift apart
# is how a green build comes to mean something different from a green machine.
#
# Recipe lines are indented with tabs. Make requires it, and gives you
# "missing separator" rather than anything helpful if they are spaces.

BINARY := alumia-relay-agent
PKG    := ./cmd/$(BINARY)
BIN    := bin/$(BINARY)
EXE    := bin/$(BINARY).exe

# The ingestion double. A development tool: it binds loopback only, keeps
# everything in memory, and exists so the loop can be watched rather than
# asserted. It is deliberately not part of cross — nothing about it ships.
DEVPKG := ./cmd/devserver
DEVBIN := bin/devserver

# The other half of the harness: it plays Timing & Scoring at the agent. Also
# development only, and also not part of cross.
FEEDPKG := ./cmd/fakefeed
FEEDBIN := bin/fakefeed

# fakefeed with a hand on it: prints every message and waits for a keypress
# before the next. A copy rather than a flag, because fakefeed's timing is part
# of what the drills and the soak measure and interactive code has no business
# in that path. cmd/fakefeed is the authoritative one; see its package comment.
CFEEDPKG := ./cmd/controlledfakefeed
CFEEDBIN := bin/controlledfakefeed

# The stand-in for the web server, for showing the agent to somebody rather
# than testing it. Not a second devserver: that one is a double built to be
# stricter than the real server, and this one is built to be forgiving, because
# a rejection in front of an audience makes the agent quarantine a runner.
DEMOPKG := ./cmd/demoserver
DEMOBIN := bin/demoserver

.DEFAULT_GOAL := check
.PHONY: help check fmt vet test test-windows tidy cross cross-demo build devserver fakefeed controlledfakefeed demoserver harness drill soak cover fuzz crash-canary clean

FUZZTIME ?= 30s
FUZZPKG  := ./internal/protocol
STOREPKG := ./internal/store

help:
	@echo "check  everything CI runs: fmt, vet, tidy, test -race, crash canary, cross-compile"
	@echo "fmt    fail if any file is not gofmt-formatted"
	@echo "vet    go vet ./..."
	@echo "test   go test -race ./..."
	@echo "tidy   fail if go.mod or go.sum would change"
	@echo "cross  compile for windows/amd64 — proves it builds, nothing more"
	@echo "cross-demo  build demoserver for windows/amd64, for a demonstration"
	@echo "build  build for this machine, into $(BIN)"
	@echo "devserver  build the ingestion double, into $(DEVBIN)"
	@echo "fakefeed   build the scripted race, into $(FEEDBIN)"
	@echo "demoserver build the stand-in web server, into $(DEMOBIN)"
	@echo "controlledfakefeed  the feed you drive by hand, into $(CFEEDBIN)"
	@echo "harness    build all three halves of the local harness"
	@echo "drill      run the real binaries against each other and break them"
	@echo "soak       break both ends at random: make soak SOAKTIME=4h"
	@echo "cover  test coverage, per package"
	@echo "fuzz   search for new crashes: make fuzz FUZZTIME=5m"
	@echo "crash-canary  prove the crash test can fail — run by check"
	@echo "test-windows  every package's tests, no -race — run on Windows by CI"
	@echo "clean  remove bin/"

check: fmt vet tidy test crash-canary cross

# gofmt -l prints the files that need formatting and exits 0 either way, so a
# rule that merely runs it passes no matter what it printed. The output is the
# result; the exit status carries no information. Everything below is one
# command because each recipe line gets its own shell, and a variable set on
# one line is gone by the next.
fmt:
	@out=$$(gofmt -l .); \
	if [ -n "$$out" ]; then \
		echo "gofmt: not formatted:"; \
		echo "$$out"; \
		exit 1; \
	fi

vet:
	go vet ./...

# Catches go.mod drifting from what the code actually imports. The dependency
# sat marked "// indirect" for three commits while config.go imported it
# directly, and only a build noticed.
tidy:
	go mod tidy -diff

test:
	go test -race ./...

# Every package's tests, built and run natively on Windows by CI's
# windows-tests job. The other Windows jobs run the .exe that ships; this one
# runs test binaries built on Windows, because what they test is behaviour
# there — file locking, the clock, killing a process — which Linux cannot show.
# Not -race: on Windows the race detector needs a C compiler, and `test` already
# runs it on Linux. -count=1 so a cached pass is never reported as this run's.
# -v so the log also shows what was skipped: a test that skips on Windows has
# not run there, and only its SKIP line says so.
test-windows:
	go test -count=1 -timeout 5m -v ./...

# Compiles for the machine this ships to. It proves the code builds for
# windows/amd64 and nothing else — not that it runs, and not that it is
# correct. The Phase 0 gate is a Windows runner executing the .exe against a
# real config file, and this target is not a substitute for it.
cross:
	@mkdir -p bin
	GOOS=windows GOARCH=amd64 go build -o $(EXE) $(PKG)

build:
	@mkdir -p bin
	go build -o $(BIN) $(PKG)

devserver:
	@mkdir -p bin
	go build -o $(DEVBIN) $(DEVPKG)

fakefeed:
	@mkdir -p bin
	go build -o $(FEEDBIN) $(FEEDPKG)

controlledfakefeed:
	@mkdir -p bin
	go build -o $(CFEEDBIN) $(CFEEDPKG)

demoserver:
	@mkdir -p bin
	go build -o $(DEMOBIN) $(DEMOPKG)

# demoserver for Windows, and deliberately not part of `cross`.
#
# `cross` is about the thing that ships, and this does not ship — it is the
# stand-in web server, for showing the agent to somebody on a machine that is
# not this one. It gets a target of its own because the alternative is typing
# the GOOS line from memory on the morning of a demonstration, and because
# nothing about it belongs in the check that guards the release.
#
# The agent must still reach it over loopback: upload.endpoint refuses plain
# http to anything but the local machine, so the demo server runs on the same
# Windows laptop as the agent. See the client demo page in the wiki.
cross-demo:
	@mkdir -p bin
	GOOS=windows GOARCH=amd64 go build -o $(DEMOBIN).exe $(DEMOPKG)

harness: devserver fakefeed demoserver controlledfakefeed

# The only tests in this project that run processes rather than packages: three
# real binaries, real sockets, a real SQLite file, a real signal. They are
# behind a build tag and out of `check` because they are slow and because a
# suite that spawns processes has no business running on every save — but they
# are the only evidence the Phase 4 gate can be built from, since "the whole
# loop survives each fault" is a claim about the whole loop.
drill:
	go test -tags drill -count=1 -timeout 10m ./drills/...

# The same harness, left running, breaking both ends at random. The Phase 6 gate
# is four hours of this; SOAKTIME is short by default so that running it by
# accident costs a minute rather than an afternoon.
#
# The Go timeout has to outlast the soak, or the test binary is killed mid-race
# and reports a panic instead of a result. It is a fixed ceiling rather than
# something derived from SOAKTIME, so a soak longer than a day is the one case
# it does not cover — said plainly, because the comment here used to claim the
# timeout was derived when it never was, and a comment describing a mechanism
# the code does not have is how the real one gets deleted as redundant.
SOAKTIME ?= 2m
# 0 picks a seed and prints it; pass the printed one back to replay a failure.
SOAKSEED ?= 0
soak:
	go test -tags drill -count=1 -run TestSoak -v -timeout=24h ./drills/... -soak=$(SOAKTIME) -soak-seed=$(SOAKSEED)

cover:
	@mkdir -p bin
	go test -coverprofile=bin/cover.out ./...
	go tool cover -func=bin/cover.out | tail -1

# The crash test has only ever passed, and green is also what it would be if its
# assertions were vacuous, or if the child never wrote anything. This runs it
# against two deliberately broken writers and requires it to FAIL on each, on
# the check written for that break:
#
#   split  commits each record on its own instead of the batch as a
#          transaction; the batch check must find it.
#   early  says a batch is stored one batch before it stores it; the check
#          that every announced batch is on disk must find it.
#
# The break is in the writer, not in the test: every assertion is left exactly
# as it is. A canary that weakened an assertion in order to fail would prove
# nothing at all.
#
# The output is read, not only the exit status. Until 21 Nov 2026 any failure
# counted: a build error, a timeout or a package that does not exist all
# printed "failed as it must". Now only the check's own message does; a pass,
# or a failure of any other kind, fails this target and shows the output. The
# two messages are in internal/store/crash_test.go, and must not change
# without this.
#
# It is part of check because a proof nobody runs stops being one. It costs
# about a second.
CANARY_RUN = go test -tags crashcanary -count=1 -v -run '^TestCrashMidWriteLosesNothing$$' $(STOREPKG)

# $(call canary,writer,the message its check prints)
define canary
	@out=$$(ALUMIA_CRASH_CANARY=$(1) $(CANARY_RUN) 2>&1); \
	if printf '%s\n' "$$out" | grep -q -- '$(2)'; then \
		echo "crash-canary $(1): the crash test failed as it must"; \
	elif printf '%s\n' "$$out" | grep -q -- '--- PASS: TestCrashMidWriteLosesNothing'; then \
		echo "crash-canary $(1): the crash test PASSED against a deliberately broken writer."; \
		echo "              its assertions are not reaching the thing they describe."; \
		exit 1; \
	else \
		printf '%s\n' "$$out" | tail -n 30; \
		echo "crash-canary $(1): the crash test did not fail on its check, so it proved nothing (output above)."; \
		exit 1; \
	fi
endef

crash-canary:
	$(call canary,split,a transaction committed part of itself)
	$(call canary,early,was acknowledged and is not on disk)

# Deliberately not part of check. Fuzzing is unbounded, so how long it runs is
# a choice rather than a fact, and a check that sometimes fails for want of
# time is a check people learn to ignore.
#
# What check does run is the seed corpus, and that is the part that matters for
# regressions: every input a fuzzer has ever failed on is written into
# testdata/fuzz/ and executed by plain `go test` with no flag and no target of
# its own. A bug found once cannot come back quietly.
#
# go test fuzzes one target at a time, hence the loop.
fuzz:
	@for t in $$(go test -list 'Fuzz.*' $(FUZZPKG) | grep '^Fuzz'); do \
		echo "== $$t ($(FUZZTIME))"; \
		go test -run '^$$' -fuzz="^$$t$$" -fuzztime=$(FUZZTIME) $(FUZZPKG) || exit 1; \
	done

clean:
	rm -rf bin/
