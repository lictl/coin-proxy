GOLANGCI_LINT := go run github.com/golangci/golangci-lint/v2/cmd/golangci-lint@v2.16.0
GOVULNCHECK   := go run golang.org/x/vuln/cmd/govulncheck@v1.11.0

.PHONY: build test lint vuln e2e check
build:
	go build -o coin-proxy ./cmd/coin-proxy

test:
	go test -race ./...

lint:
	$(GOLANGCI_LINT) run ./...

vuln:
	$(GOVULNCHECK) ./...

# End-to-end: starts real nodes and the proxy image with Docker Compose.
e2e:
	go test -tags e2e -count=1 -v -timeout 15m ./e2e/...

check: lint vuln test
