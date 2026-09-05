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

.DEFAULT_GOAL := check
.PHONY: help check fmt vet test tidy cross build cover clean

help:
	@echo "check  everything CI runs: fmt, vet, tidy, test -race, windows cross-compile"
	@echo "fmt    fail if any file is not gofmt-formatted"
	@echo "vet    go vet ./..."
	@echo "test   go test -race ./..."
	@echo "tidy   fail if go.mod or go.sum would change"
	@echo "cross  compile for windows/amd64 — proves it builds, nothing more"
	@echo "build  build for this machine, into $(BIN)"
	@echo "cover  test coverage, per package"
	@echo "clean  remove bin/"

check: fmt vet tidy test cross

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

cover:
	@mkdir -p bin
	go test -coverprofile=bin/cover.out ./...
	go tool cover -func=bin/cover.out | tail -1

clean:
	rm -rf bin/
