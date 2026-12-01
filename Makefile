GO ?= go
GOFLAGS ?= -p=2 -trimpath
export GOFLAGS

.PHONY: build test check
test:
	$(GO) test ./...

check:
	$(GO) vet ./...

build:
	@mkdir -p bin
	CGO_ENABLED=0 $(GO) build -o bin/server ./cmd/server
