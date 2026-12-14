# renovate: datasource=go depName=github.com/golangci/golangci-lint/v2
GOLANGCI_LINT ?= go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.15.0

# What the library must never import: a watcher for one platform should not
# carry another's SDK.
PLATFORMS := (^|/)(k8s\.io|sigs\.k8s\.io|aws[^/]*)(/|$$)
# The one direct dependency allowed.
DIRECT := github.com/prometheus/client_golang

default: test

.PHONY: build
build:
	go build -o bin/ ./cmd/fake-signals

.PHONY: test
test:
	go test ./... -count=1 -race

.PHONY: fmt
fmt:
	gofmt -w .

.PHONY: lint
lint:
	go vet ./...
	test -z "$$(gofmt -l .)"
	$(GOLANGCI_LINT) run ./...

# No platform's SDK among the dependencies, the tests' included, and one
# direct dependency.
.PHONY: pure
pure:
	@deps="$$(go list -deps -test ./...)" || exit 1; \
	if echo "$$deps" | grep -E '$(PLATFORMS)'; then \
	  echo "the library imports a platform's SDK (above)" >&2; exit 1; \
	fi
	@direct="$$(go list -m -f '{{if not (or .Indirect .Main)}}{{.Path}}{{end}}' all)" || exit 1; \
	if [ "$$direct" != "$(DIRECT)" ]; then \
	  echo "direct dependencies are $$direct; only $(DIRECT) is allowed" >&2; exit 1; \
	fi
