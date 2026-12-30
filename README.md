# CargoWatch

CargoWatch is a self-hosted security monitoring and investigation backend (SIEM) for Kubernetes. [CargoAgent](https://github.com/n0kk23/cargoagent) collects audit, runtime, network and Pod security events from monitored clusters and sends batches over gRPC with mutual TLS. CargoWatch queues the batches in NATS JetStream or Apache Kafka, evaluates CEL detection rules and stores events and alerts in ClickHouse. Its REST API supports investigations, incident tracking and administration with OIDC sign-in and scoped roles.

The REST API is experimental and may change between releases.

## Deployment

Sign in to `ghcr.io` with access to the CargoWatch package, then pull the default Distroless image or the Debian diagnostic image.

```sh
docker pull ghcr.io/n0kk23/cargowatch:0.1.0
docker pull ghcr.io/n0kk23/cargowatch:0.1.0-debian
```

1. Prepare ClickHouse with Keeper, either NATS JetStream or Apache Kafka, and an OIDC client such as Keycloak. Configure the OIDC callback at `<public-url>/auth/callback` and include the groups claim in the ID token.
2. Run `/usr/local/bin/cargowatch-migrate` from the same image once per database before starting backend replicas.
3. Set the environment below. Mount `server.crt`, `server.key` and `ca.crt` read-only in the TLS directory and make them readable by UID 65532. Expose REST over HTTPS and route agent gRPC with TLS passthrough. The image listens for REST on port `8080` by default. Check `/readyz` before sending traffic.
4. Register each monitored cluster and agent in CargoWatch, then deploy [CargoAgent](https://github.com/n0kk23/cargoagent) in those clusters. The backend can run outside Kubernetes.

## Environment variables

| Variable | Default | Purpose |
| --- | --- | --- |
| `CARGOWATCH_CLICKHOUSE_DSN` | Empty | ClickHouse connection DSN. Required by the backend and migrator. |
| `CARGOWATCH_BROKER_TYPE` | Empty | Broker type. Required, either `nats` or `kafka`. |
| `CARGOWATCH_BROKER_URL` | Empty | NATS URL or comma-separated Kafka bootstrap addresses. Required. |
| `CARGOWATCH_BROKER_NAMESPACE` | Empty | Broker resource namespace. Set a distinct value per installation on a shared broker. |
| `CARGOWATCH_BROKER_CREDENTIALS` | Empty | Path to a NATS credentials file. |
| `CARGOWATCH_KAFKA_TLS_ENABLED` | `false` | Enable Kafka TLS. |
| `CARGOWATCH_KAFKA_TLS_CA_FILE` | Empty | Path to a custom CA bundle for Kafka TLS. |
| `CARGOWATCH_KAFKA_SASL_MECHANISM` | Empty | Kafka SASL mechanism. Requires TLS. |
| `CARGOWATCH_KAFKA_SASL_USERNAME` | Empty | Username. Required when Kafka SASL is enabled. |
| `CARGOWATCH_KAFKA_SASL_PASSWORD` | Empty | Password. Required when Kafka SASL is enabled. |
| `CARGOWATCH_GRPC_ADDR` | Empty | gRPC listen address, for example `0.0.0.0:9090` in a container. Required. |
| `CARGOWATCH_TLS_DIR` | `/etc/cargowatch/tls` | Directory containing the mTLS PEM files. |
| `CARGOWATCH_AUTH_ENABLED` | `true` | Enable user API authentication. |
| `CARGOWATCH_PUBLIC_URL` | Empty | Public site origin. Required with authentication enabled. |
| `CARGOWATCH_OIDC_ISSUER` | Empty | OIDC issuer URL. Required with authentication enabled. |
| `CARGOWATCH_OIDC_CLIENT_ID` | Empty | OIDC client ID. Required with authentication enabled. |
| `CARGOWATCH_OIDC_CLIENT_SECRET` | Empty | Secret for a confidential OIDC client. |
| `CARGOWATCH_OIDC_ADMIN_GROUP` | Empty | Exact OIDC group name for initial administrator access. |
| `CARGOWATCH_OIDC_GROUPS_CLAIM` | `cargowatch_groups` | Claim containing the user's groups. |
| `CARGOWATCH_OIDC_GROUPS_SCOPE` | Empty | Extra OIDC scope for group membership. |
| `CARGOWATCH_METRICS_ENABLED` | `false` | Expose Prometheus metrics at `/metrics`. |
| `CARGOWATCH_ALERTS_ENABLED` | `false` | Initial automatic detection mode on a fresh database. |
| `CARGOWATCH_DETECTION_RULES_FILE` | Empty | Path to a YAML file with additional CEL rules. |
| `CARGOWATCH_ALERTMANAGER_URL` | Empty | Base URL that enables Alertmanager delivery. |
| `CARGOWATCH_ALERTMANAGER_CHANNELS` | Empty | Available Alertmanager delivery channels. |
| `CARGOWATCH_HTTP_IMPORT_TOKEN` | Empty | Token for manual HTTP event import. At least 32 bytes. |

Additional limits, timeouts and delivery settings are defined in [`internal/config`](internal/config).
