GO ?= $(shell command -v go1.27.4 || ([ -x "$(HOME)/go/bin/go1.27.4" ] && echo "$(HOME)/go/bin/go1.27.4") || command -v go)
GOLANGCI_LINT ?= $(shell command -v golangci-lint || ([ -x "$(HOME)/go/bin/golangci-lint" ] && echo "$(HOME)/go/bin/golangci-lint") || echo "golangci-lint")
GOROOT_BIN := $(shell $(GO) env GOROOT)/bin
LINT_PATH := $(GOROOT_BIN):$(dir $(GOLANGCI_LINT)):$(PATH)
PODMAN ?= podman
PKGS := $(shell $(GO) list ./... | grep -v '/data/')

.PHONY: build vet lint fmt test check images test-integration

build:
	$(GO) build $(PKGS)

vet:
	$(GO) vet $(PKGS)

lint:
	PATH="$(LINT_PATH)" $(GOLANGCI_LINT) run ./...

fmt:
	PATH="$(LINT_PATH)" $(GOLANGCI_LINT) fmt ./...

test:
	$(GO) test -count=1 -race $(PKGS)

check: lint test build

images:
	$(PODMAN) build -t ai-agent-world/agent:latest -f container/agent/Containerfile .
	$(PODMAN) build -t ai-agent-world/hub:latest -f container/hub/Containerfile .

test-integration:
	PODMAN_INTEGRATION=1 $(GO) test -v -count=1 -tags=integration ./sandbox/...
