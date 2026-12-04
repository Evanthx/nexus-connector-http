.PHONY: generate clients build test lint fmt vet workflowcheck ci docs configui version

# nexgen is downloaded from its GitHub release into .build/ the first time it is needed.
NEXGEN_VERSION := 0.2.9
NEXGEN_OS := $(if $(filter Darwin,$(shell uname -s)),apple-darwin,unknown-linux-gnu)
NEXGEN_ARCH := $(if $(filter arm64 aarch64,$(shell uname -m)),aarch64,x86_64)
NEXGEN := .build/nexgen-$(NEXGEN_VERSION)

$(NEXGEN):
	mkdir -p .build
	curl --silent --show-error --fail --location https://github.com/temporalio/nexgen/releases/download/v$(NEXGEN_VERSION)/nexgen-v$(NEXGEN_VERSION)-$(NEXGEN_ARCH)-$(NEXGEN_OS).tar.gz | tar --extract --gzip --directory .build nexgen
	mv .build/nexgen $@

# nexgen never deletes files, so a stale one from an earlier run would stay behind.
generate: $(NEXGEN)
	rm -rf generated/httpapi
	$(NEXGEN) go http.nexusrpc.yaml --output generated/httpapi
	gofmt -w generated/httpapi

# Generates callers in every language nexgen supports, to show what they look like. Not committed.
clients: $(NEXGEN)
	rm -rf .build/clients
	$(NEXGEN) go http.nexusrpc.yaml --output .build/clients/go/httpapi
	$(NEXGEN) python http.nexusrpc.yaml --output .build/clients/python/httpapi
	$(NEXGEN) typescript http.nexusrpc.yaml --output .build/clients/typescript/httpapi
	$(NEXGEN) java http.nexusrpc.yaml --output .build/clients/java/httpapi --package-name com.example.httpapi

# Regenerates docs/setup.md's tables of environment variables from setup/settings.go.
docs:
	go run ./configui/gendocs --file docs/setup.md

# Serves the setup page on http://localhost:8090, for working out and testing the variables.
configui:
	go run ./configui --addr localhost:8090

build:
	go build ./...

test:
	go test -race -count=1 ./...

fmt:
	golangci-lint run --fix --timeout=5m

vet:
	go vet ./...

workflowcheck:
	go vet -vettool=$$(go env GOPATH)/bin/workflowcheck ./...

lint:
	golangci-lint run --timeout=5m

# Prints the release version from version/version.go, failing unless it is a valid one.
version:
	.github/scripts/version.sh

ci: version vet workflowcheck lint test
