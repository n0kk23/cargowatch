# CargoWatch development tasks.
#
# List tasks:
#   just --list
#
# Override variables before the recipe:
#   just race=false test
#   just integration=true test
#   just skip_golangci=true lint
#   just agent_release=true agent-build
#
# Positional recipe arguments are described in each recipe's comment.

set shell := ["bash", "-euo", "pipefail", "-c"]

container_engine := env("CARGOWATCH_CONTAINER_ENGINE", "docker")
race := env("CARGOWATCH_TEST_RACE", "true")
integration := env("CARGOWATCH_TEST_INTEGRATION", "false")
test_count := env("CARGOWATCH_TEST_COUNT", "")
test_timeout := env("CARGOWATCH_TEST_TIMEOUT", "")
skip_golangci := env("CARGOWATCH_SKIP_GOLANGCI", "false")
agent_release := env("CARGOWATCH_AGENT_RELEASE", "false")
log_follow := env("CARGOWATCH_LOG_FOLLOW", "true")
log_tail := env("CARGOWATCH_LOG_TAIL", "200")

golangci := if skip_golangci == "false" { "golangci-lint run" } else { "true" }

# Show available tasks.
default:
    @just --list

# Start dependencies, migrate and run the backend. Args: [listen-address] [backend-args...]
dev listen="" *args: up migrate
    go run ./cmd/cargowatch {{ if listen != "" { "-listen " + quote(listen) } else { "" } }} {{ args }}

# Run the backend. Args: [listen-address] [backend-args...]
run listen="" *args:
    go run ./cmd/cargowatch {{ if listen != "" { "-listen " + quote(listen) } else { "" } }} {{ args }}

# Apply ClickHouse and PostgreSQL migrations. Args: [timeout]
migrate timeout="30s":
    go run ./cmd/cargowatch migrate -timeout {{ quote(timeout) }}

# Start local dependencies and wait for healthchecks. Args: [services...]
up *services:
    {{ container_engine }} compose up -d --wait {{ services }}

# Stop local dependencies.
down:
    {{ container_engine }} compose down

# Stop local dependencies and remove their named volumes.
down-volumes:
    {{ container_engine }} compose down --volumes

# Show Compose service status.
status:
    {{ container_engine }} compose ps

# Show Compose logs. Args: [service]
logs service="":
    {{ container_engine }} compose logs --tail {{ log_tail }} {{ if log_follow == "true" { "--follow" } else { "" } }} {{ service }}

# Run Go tests. Args: [package] [test-name-regex] [test-binary-args...]
test package="./..." filter="" *args:
    go test {{ if race == "true" { "-race" } else { "" } }} {{ if integration == "true" { "-tags=integration" } else { "" } }} {{ if test_count != "" { "-count " + test_count } else { "" } }} {{ if test_timeout != "" { "-timeout " + quote(test_timeout) } else { "" } }} {{ if filter != "" { "-run " + quote(filter) } else { "" } }} {{ quote(package) }} {{ args }}

# Run Go integration tests. Args: [package] [test-name-regex] [test-binary-args...]
test-integration package="./..." filter="" *args:
    just race={{ race }} integration=true test {{ quote(package) }} {{ quote(filter) }} {{ args }}

# Build the backend. Args: [output-path]
build output="bin/cargowatch":
    go build -trimpath -o {{ quote(output) }} ./cmd/cargowatch

# Run go generate for sqlc and Protobuf.
generate:
    go generate ./...

# Format Go and Rust sources.
fmt:
    go fmt ./...
    cargo fmt --manifest-path agent/Cargo.toml --all

# Check Go and Rust formatting without changing files.
fmt-check:
    #!/usr/bin/env bash
    set -euo pipefail

    files=$(find . -type d \( -name .git -o -name target -o -name bin \) -prune -o -type f -name '*.go' -exec gofmt -l {} +)
    if [[ -n "$files" ]]; then
        echo "Go files need formatting:" >&2
        printf '%s\n' "$files" >&2
        exit 1
    fi

    cargo fmt --manifest-path agent/Cargo.toml --all --check

# Run Go vet, golangci-lint and strict Clippy.
lint:
    go vet -tags=integration ./...
    {{ golangci }}
    cargo clippy --manifest-path agent/Cargo.toml --all-targets --all-features -- -D warnings -D clippy::pedantic

# Run formatting, linting and all tests. Use `just integration=true check` for integration tests.
check: fmt-check lint
    just race={{ race }} integration={{ integration }} test
    cargo test --manifest-path agent/Cargo.toml

# Build the Rust agent.
agent-build:
    cargo build --manifest-path agent/Cargo.toml {{ if agent_release == "true" { "--release" } else { "" } }}

# Run Rust agent tests. Args: [package] [test-target] [test-binary-args...]
agent-test package="" target="" *args:
    cargo test --manifest-path agent/Cargo.toml {{ if package != "" { "--package " + quote(package) } else { "" } }} {{ if target != "" { "--test " + quote(target) } else { "" } }} {{ if args != "" { "-- " + args } else { "" } }}

# Run strict Clippy on every agent target and feature.
agent-clippy:
    cargo clippy --manifest-path agent/Cargo.toml --all-targets --all-features -- -D warnings -D clippy::pedantic

# Format Rust agent sources.
agent-fmt:
    cargo fmt --manifest-path agent/Cargo.toml --all

# Check Rust agent formatting without changing files.
agent-fmt-check:
    cargo fmt --manifest-path agent/Cargo.toml --all --check

# Remove local build output and the Go test cache.
clean:
    go clean -testcache
    rm -rf bin

# Remove Rust build artifacts as well.
clean-all: clean
    cargo clean --manifest-path agent/Cargo.toml
