# CargoWatch development tasks.
#
# List tasks:
#   just --list
#
# Override variables before the recipe:
#   just race=false test
#   just integration=true test
#   just skip_golangci=true lint
#
# Positional recipe arguments are described in each recipe's comment.

set shell := ["bash", "-euo", "pipefail", "-c"]
set dotenv-load

container_engine := env("CARGOWATCH_CONTAINER_ENGINE", "docker")
race := env("CARGOWATCH_TEST_RACE", "true")
integration := env("CARGOWATCH_TEST_INTEGRATION", "false")
test_count := env("CARGOWATCH_TEST_COUNT", "")
test_timeout := env("CARGOWATCH_TEST_TIMEOUT", "")
skip_golangci := env("CARGOWATCH_SKIP_GOLANGCI", "false")
log_follow := env("CARGOWATCH_LOG_FOLLOW", "true")
log_tail := env("CARGOWATCH_LOG_TAIL", "200")
dev_pid_file := "bin/cargowatch-dev.pid"

golangci := if skip_golangci == "false" { "golangci-lint run" } else { "true" }

# Show available tasks.
default:
    @just --list

# Start local dependencies, apply migrations and run the backend. Args: [listen-address] [backend-args...]
dev listen="" *args:
    #!/usr/bin/env bash
    set -euo pipefail

    if [[ -z "${CARGOWATCH_BROKER_TYPE:-}" ]]; then
        if [[ ! -t 0 ]]; then
            printf '%s\n' 'Set CARGOWATCH_BROKER_TYPE to nats or kafka (example: CARGOWATCH_BROKER_TYPE=nats just dev).' >&2
            exit 1
        fi
        if ! IFS= read -r -p 'Choose a broker (nats or kafka): ' CARGOWATCH_BROKER_TYPE; then
            printf '\n%s\n' 'Broker selection cancelled.' >&2
            exit 1
        fi
    fi

    services=(clickhouse)
    case "$CARGOWATCH_BROKER_TYPE" in
        nats) services+=(broker) ;;
        kafka)
            services+=(kafka)
            # Use the Compose listener for local Kafka when the URL is absent or configured for NATS.
            case "${CARGOWATCH_BROKER_URL:-}" in
                ''|nats://*) export CARGOWATCH_BROKER_URL=kafka://localhost:9092 ;;
            esac
            ;;
        *) printf '%s\n' 'Invalid broker type. Choose nats or kafka.' >&2; exit 1 ;;
    esac
    export CARGOWATCH_BROKER_TYPE

    case "${CARGOWATCH_AUTH_ENABLED:-true}" in
        true) services+=(keycloak) ;;
        false) ;;
        *) printf '%s\n' 'CARGOWATCH_AUTH_ENABLED must be true or false' >&2; exit 1 ;;
    esac

    mkdir -p bin
    dev_dir=$(mktemp -d "$PWD/bin/cargowatch-dev.XXXXXXXX")
    server_pid=
    owns_pid_file=false
    cleanup() {
        if [[ -n "$server_pid" ]]; then
            kill -TERM "$server_pid" 2>/dev/null || true
            wait "$server_pid" || true
        fi
        if "$owns_pid_file"; then
            rm -f -- {{ quote(dev_pid_file) }}
        fi
        rm -f -- "$dev_dir/pid" "$dev_dir/cargowatch" "$dev_dir/server.crt" "$dev_dir/server.key" "$dev_dir/ca.crt"
        rmdir -- "$dev_dir"
    }
    trap cleanup EXIT
    trap 'exit 0' INT TERM

    # Publish the launcher PID and identity together so dev-stop can verify the process before signaling it.
    process_identity=$(ps -ww -p "$$" -o lstart= -o args=)
    printf '%s\n' "$$" "$process_identity" > "$dev_dir/pid"
    if ! ln "$dev_dir/pid" {{ quote(dev_pid_file) }}; then
        printf '%s\n' 'A local backend launch is already registered. Run just dev-stop to stop it or clear stale state.' >&2
        exit 1
    fi
    owns_pid_file=true

    # Generate a loopback certificate for this run when no TLS directory was supplied.
    if [[ -z "${CARGOWATCH_TLS_DIR+x}" ]]; then
        openssl req -x509 -newkey rsa:2048 -nodes -days 30 \
            -subj '/CN=CargoWatch local' -addext 'subjectAltName=IP:127.0.0.1,DNS:localhost,IP:::1' \
            -keyout "$dev_dir/server.key" -out "$dev_dir/server.crt"
        cp "$dev_dir/server.crt" "$dev_dir/ca.crt"
        export CARGOWATCH_TLS_DIR="$dev_dir"
    fi

    {{ quote(just_executable()) }} up "${services[@]}"
    {{ quote(just_executable()) }} migrate
    go build -o "$dev_dir/cargowatch" ./cmd/cargowatch
    "$dev_dir/cargowatch" {{ if listen != "" { "-listen " + quote(listen) } else { "" } }} {{ args }} &
    server_pid=$!
    status=0
    wait "$server_pid" || status=$?
    server_pid=
    exit "$status"

# Start the backend with user authentication disabled. Args: [listen-address] [backend-args...]
dev-no-keycloak listen="" *args:
    CARGOWATCH_AUTH_ENABLED=false {{ quote(just_executable()) }} dev {{ quote(listen) }} {{ args }}

# Stop the local backend and its Compose services, preserving database volumes.
dev-stop:
    #!/usr/bin/env bash
    set -euo pipefail

    pid_file={{ quote(dev_pid_file) }}
    if [[ -f "$pid_file" ]]; then
        if { read -r dev_pid && IFS= read -r identity; } < "$pid_file" &&
            [[ "$dev_pid" =~ ^[1-9][0-9]*$ && -n "$identity" ]] &&
            [[ "$(ps -ww -p "$dev_pid" -o lstart= -o args=)" == "$identity" ]]; then
            kill -TERM "$dev_pid" 2>/dev/null || true
            while [[ "$(ps -ww -p "$dev_pid" -o lstart= -o args=)" == "$identity" ]]; do
                sleep 0.2
            done
        else
            rm -f -- "$pid_file"
        fi
    fi

    {{ quote(just_executable()) }} down

# Run the backend. Args: [listen-address] [backend-args...]
run listen="" *args:
    go run ./cmd/cargowatch {{ if listen != "" { "-listen " + quote(listen) } else { "" } }} {{ args }}

# Apply ClickHouse migrations. Args: [timeout]
migrate timeout="30s":
    go run ./deploy/migrate -timeout {{ quote(timeout) }}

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

# Format Go sources.
fmt:
    go fmt ./...

# Check Go formatting without changing files.
fmt-check:
    #!/usr/bin/env bash
    set -euo pipefail

    files=$(find . -type d \( -name .git -o -name target -o -name bin \) -prune -o -type f -name '*.go' -exec gofmt -l {} +)
    if [[ -n "$files" ]]; then
        echo "Go files need formatting:" >&2
        printf '%s\n' "$files" >&2
        exit 1
    fi

# Run Go vet and golangci-lint.
lint:
    go vet -tags=integration ./...
    {{ golangci }}

# Run formatting, linting and all tests. Use `just integration=true check` for integration tests.
check: fmt-check lint
    just race={{ race }} integration={{ integration }} test

# Remove local build output and the Go test cache.
clean:
    go clean -testcache
    rm -rf bin
