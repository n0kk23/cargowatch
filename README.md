# CargoWatch

CargoWatch is a self-hosted security information and event management (SIEM) backend for Kubernetes. One installation can serve multiple clusters and starts with an empty cluster registry. The Go backend runs outside Kubernetes and receives telemetry from agents over gRPC with mutual TLS.

**Kubernetes agent** · [CargoAgent on GitHub](https://github.com/n0kk23/cargoagent)

## What it does

- Collects Kubernetes audit events, Tetragon process events, Cilium Hubble flows, Deployment environment changes, container image observations, and Pod security settings.
- Evaluates built-in and custom CEL detection rules, tracks alert status, and correlates successful `pods/exec` requests with observed processes.
- Builds a Pod timeline from audit events, process events, network flows, and security observations.
- Uses OIDC groups to assign roles at installation, cluster, or namespace scope.
- Reports collector readiness and processing progress per cluster and source.

## Architecture

```mermaid
---
config:
  htmlLabels: false
  flowchart:
    nodeSpacing: 28
    rankSpacing: 32
    wrappingWidth: 215
---
flowchart TB
    subgraph Clusters["Monitored Kubernetes clusters"]
        Prod["Production<br/>CargoAgent"]
        Stage["Staging<br/>CargoAgent"]
        Dev["Development<br/>CargoAgent"]
    end

    subgraph Installation["CargoWatch"]
        Ingest["gRPC ingest<br/>Agent identity and cluster UUID"]
        Broker["Message broker<br/>NATS JetStream or Apache Kafka"]
        Worker["Event processing<br/>Normalize, persist, run CEL rules"]
        DB[("ClickHouse<br/>Events, alerts, cluster registry, roles")]
        API["REST API<br/>Investigations and administration"]

        Ingest -->|Publish batches| Broker
        Broker -->|Consume asynchronously| Worker
        Worker -->|Write events and alerts| DB
        Ingest -.->|Look up agent registration| DB
        API <-->|Read and update| DB
    end

    Dev -->|mTLS| Ingest
    Stage -->|mTLS| Ingest
    Prod -->|mTLS| Ingest
    Analyst["Analyst or API client"] -->|HTTPS| API
    Provider["Identity provider"] <-->|OIDC| API

    style Clusters fill:transparent,stroke:#5981c5
    style Installation fill:transparent,stroke:#8264b0
    classDef agent fill:#e7f0ff,stroke:#5981c5,color:#142d53,stroke-width:2px
    classDef backend fill:#ede8fa,stroke:#8264b0,color:#322452,stroke-width:2px
    classDef data fill:#dff4ec,stroke:#3e8873,color:#133e34,stroke-width:2px
    class Prod,Stage,Dev agent
    class Ingest,Worker,API backend
    class Broker,DB data
```

1. **Collect and queue.** In each cluster, CargoAgent collects enabled sources such as Kubernetes Audit, Tetragon process events, and Cilium Hubble flows. It writes batches to a durable local queue and retries delivery with the same batch IDs after a connection drop.
2. **Authenticate and accept.** CargoWatch verifies the client certificate and resolves the cluster from the agent registry. It sends a gRPC receipt after broker acceptance. Storage and detection run asynchronously.
3. **Process and detect.** The consumer normalizes the payload and writes events to ClickHouse. For supported sources it then evaluates built-in and custom CEL rules. Transient failures are retried. Invalid payloads and batches with rule evaluation errors go to quarantine. Alerts from successful rules are saved before quarantine.
4. **Investigate and operate.** Analysts query events and alerts through the REST API with OIDC-based permissions. Each collector sends periodic Ready reports. CargoWatch tracks successful batch processing separately, so a collector can still be reporting while processing is delayed.

CargoWatch stores events under their registered cluster UUID and applies cluster or namespace scope to user queries.

### Example investigation

For a successful `kubectl exec`, start with the Kubernetes Audit record in `GET /v1/events`. Open `GET /v1/events/{audit_id}/runtime` to see candidate Tetragon processes, observed exits, and available Hubble flow context from the search window. The result reports when a single process is a possible match or when multiple candidates or overlapping requests make the correlation ambiguous.

For the broader sequence of activity, query `GET /v1/pods/{namespace}/{pod}/timeline`. The timeline combines audit events, processes, flows, and Pod security observations in time order. Use the same `cluster_id` throughout the investigation. Matching detection rules appear in `GET /v1/alerts` with source context.

### Demo results

The screenshots below use historical data from the local Compose demo. CargoAgent sent Kubernetes Audit fixtures over mTLS through NATS JetStream to ClickHouse.

| Scenario | Observed result |
| --- | --- |
| Audit ingestion and detection | 14 batches processed and 42 alert writes across three rules. |
| Duplicate and invalid input | One duplicate receipt and two quarantined batches. |
| Temporary storage failure | Broker lag peaked at five batches and returned to zero after recovery. |
| Collector recovery | The Audit source moved from overdue to reporting on time. The dashboard tracks the last successful batch separately. |

![Grafana ingest and detection dashboard showing batch throughput, broker lag, retries, persistence latency, and alert writes](docs/images/ingest-and-detection.png)

<details>
<summary>Agent health and HTTP API dashboards</summary>

**Agent health** shows the latest Ready report and the latest processed batch by cluster and source.

![Grafana agent health dashboard showing fresh and overdue Ready reports](docs/images/agent-health.png)

**HTTP API** shows traffic, requests in flight, response latency, and error rates by method and route.

![Grafana HTTP API dashboard showing request rates, response latency, and HTTP errors](docs/images/http-api.png)

</details>

## Run locally

Install the Go version specified in [go.mod](go.mod), Docker with Compose, `just`, and OpenSSL. From the repository root, start a loopback-only backend with the bundled ClickHouse and NATS services:

```sh
CARGOWATCH_BROKER_TYPE=nats just dev-no-keycloak
```

The recipe starts the dependencies, applies the ClickHouse schema, and runs the backend in the foreground. It creates a temporary gRPC certificate for the local run unless you set `CARGOWATCH_TLS_DIR`. This recipe disables OIDC for local REST requests. Agent ingest still requires mTLS and registration.

In a second terminal, check readiness and list registered clusters:

```sh
curl --fail --silent --show-error http://127.0.0.1:8080/readyz
curl --fail --silent --show-error http://127.0.0.1:8080/v1/clusters
```

Use `just dev-stop` to stop the backend and its Compose services while preserving database volumes.

## Self-hosted deployment

[The deployment Compose file](deploy/compose.yaml) runs the backend, a one-shot migration service, ClickHouse, and NATS JetStream. Use a fresh ClickHouse database and one backend instance per database.

Build an image and set the deployment variables in a separate Compose environment file:

```sh
docker build -t cargowatch-backend:local .
docker compose --env-file /path/to/installation.env -f deploy/compose.yaml up -d
```

| Settings | What to provide |
| --- | --- |
| `CARGOWATCH_BACKEND_IMAGE` | The image tag, such as `cargowatch-backend:local`. |
| `CARGOWATCH_CLICKHOUSE_PASSWORD`, `CARGOWATCH_CLICKHOUSE_DSN` | Matching credentials for the bundled `cargowatch` user and database at `clickhouse:9000`. URL-encode credentials in the DSN. |
| `CARGOWATCH_BROKER_TYPE`, `CARGOWATCH_BROKER_URL` | Choose `nats` for the bundled broker at `nats://broker:4222`, or `kafka` and the bootstrap addresses of an external Kafka cluster. |
| `CARGOWATCH_TLS_DIR` | A host directory containing `server.crt`, `server.key`, and `ca.crt`. The container runs as UID 65532 and needs read access. |
| `CARGOWATCH_OIDC_ISSUER`, `CARGOWATCH_OIDC_CLIENT_ID`, `CARGOWATCH_PUBLIC_URL` | The OIDC issuer, client ID, and public origin. Register the public origin plus `/auth/callback` as the redirect URI. Set `CARGOWATCH_OIDC_CLIENT_SECRET` if the client requires one. |
| `CARGOWATCH_OIDC_ADMIN_GROUP` | The exact OIDC group name that grants initial administrator access. The default group claim is `cargowatch_groups`. Override it with `CARGOWATCH_OIDC_GROUPS_CLAIM` if needed. |

HTTP is published on `127.0.0.1:8080` for a reverse proxy by default. Agent gRPC is published on port `9090`. Expose the public HTTP origin with HTTPS and make the gRPC endpoint reachable from monitored clusters.

### Connect a cluster

1. Create a cluster with `POST /v1/clusters`, for example with the body `{"name":"staging"}`. Save the returned cluster UUID.
2. Register the agent with `PUT /v1/clusters/{cluster_id}/agents/{agent_id}`. The client certificate must carry `urn:cargowatch:agent:<agent_id>` as a URI SAN.
3. Deploy [CargoAgent's Helm chart](https://github.com/n0kk23/cargoagent/tree/main/deploy/kubernetes/cargowatch-agent) with an agent image, the HTTPS gRPC endpoint, and the name of an existing Secret containing `ca.crt`, `tls.crt`, and `tls.key`.
4. Check `GET /v1/clusters` for collector reports and source processing progress.

## API and monitoring

| Endpoint | Purpose |
| --- | --- |
| `GET /v1/events`, `GET /v1/runtime/events`, `GET /v1/network/flows` | Query audit events, process events, and network flows. |
| `GET /v1/events/{audit_id}/runtime` | Investigate a `pods/exec` audit event. |
| `GET /v1/pods/{namespace}/{pod}/timeline` | View a Pod's history across event sources. |
| `GET /v1/alerts`, `PATCH /v1/alerts/{alert_id}/status` | Review alerts and update their status. |
| `GET /healthz`, `GET /readyz` | Check liveness and dependency readiness. |
| `GET /metrics` | Scrape Prometheus metrics when `CARGOWATCH_METRICS_ENABLED=true`. |

Event and alert requests require a `cluster_id` query parameter. [Grafana dashboards](deploy/grafana) cover ingest and detection, agent health, and HTTP API metrics.

## Development

```sh
just build
just check
just test-integration
```

`just check` runs formatting checks, linters, and unit tests. Install `golangci-lint` for the default lint recipe. Integration tests use Docker through Testcontainers. The [ingest Protobuf schema](internal/ingest/v1/ingest.proto) is shared with CargoAgent. Keep both copies in sync when changing the protocol.

## License

[GNU General Public License v3.0](LICENSE).
