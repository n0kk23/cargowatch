# Deploy CargoWatch

This guide installs one CargoWatch backend with ClickHouse and NATS JetStream on a Docker host. It uses an existing Keycloak realm for operator sign-in and connects one Kubernetes cluster through CargoAgent.

## Prepare the host and Keycloak

- Install Docker with Compose and start with a fresh ClickHouse database for the current schema. The supplied Compose configuration runs one backend and enables embedded ClickHouse Keeper.
- Choose an HTTPS origin for the REST API, such as `https://cargowatch.example.com`. Configure a reverse proxy on the Docker host to forward requests to `http://127.0.0.1:8080` with the original HTTP host.
- Choose an ingest address reachable from the monitored clusters, such as `ingest.example.com:9090`. Port 9090 serves gRPC with mutual TLS. If a load balancer fronts it, use TCP passthrough so CargoWatch receives the agent's client certificate.
- In Keycloak, create an OpenID Connect client named `cargowatch` with **Standard flow** enabled. Register `https://cargowatch.example.com/auth/callback` as the valid redirect URI. For a confidential client, enable **Client authentication** and save the client secret. [Keycloak Server Administration Guide](https://www.keycloak.org/docs/latest/server_admin/index.html)
- On the client or an assigned default client scope, add a **Group Membership** mapper with token claim name `cargowatch_groups` and **Add to ID token** enabled. Add the initial operator to an administrator group and use the exact value from the claim, including the leading slash if the mapper emits full group paths. The backend and users' browsers must be able to reach the realm issuer. [Keycloak Group Membership mapper](https://www.keycloak.org/admin-api/protocol-mappers#group-membership)

## Install the backend

Place the following PEM files in a dedicated directory such as `/srv/cargowatch/tls`. The container runs as UID 65532 and must be able to traverse the directory and read the files. Restrict access to the server private key.

| File | Contents |
| --- | --- |
| `server.crt` | Server certificate and intermediate chain. The certificate must cover the ingest hostname used by agents. |
| `server.key` | Private key for the server certificate. |
| `ca.crt` | CA bundle that CargoWatch uses to verify agent client certificates. |

From the CargoWatch repository root, build the backend image.

```sh
docker build -t cargowatch-backend:local .
```

Create `/srv/cargowatch/installation.env` with restricted access. Replace the example hostnames, group, and password. Use the same ClickHouse password in both settings, URL-encoding it in the DSN when it contains reserved characters. For a confidential OIDC client, set `CARGOWATCH_OIDC_CLIENT_SECRET` in this file.

```dotenv
CARGOWATCH_BACKEND_IMAGE=cargowatch-backend:local
CARGOWATCH_CLICKHOUSE_PASSWORD='replace-with-a-generated-password'
CARGOWATCH_CLICKHOUSE_DSN='clickhouse://cargowatch:replace-with-a-generated-password@clickhouse:9000/cargowatch'
CARGOWATCH_BROKER_TYPE=nats
CARGOWATCH_BROKER_URL=nats://broker:4222
CARGOWATCH_TLS_DIR=/srv/cargowatch/tls
CARGOWATCH_PUBLIC_URL=https://cargowatch.example.com
CARGOWATCH_OIDC_ISSUER=https://sso.example.com/realms/platform
CARGOWATCH_OIDC_CLIENT_ID=cargowatch
CARGOWATCH_OIDC_ADMIN_GROUP=/CargoWatch/Admins
```

Run [the installation Compose file](../deploy/compose.yaml) with that environment file. OIDC is enabled by default.

```sh
docker compose --env-file /srv/cargowatch/installation.env -f deploy/compose.yaml config --quiet
docker compose --env-file /srv/cargowatch/installation.env -f deploy/compose.yaml up -d
docker compose --env-file /srv/cargowatch/installation.env -f deploy/compose.yaml ps -a
curl --fail --silent --show-error http://127.0.0.1:8080/readyz
```

The `migrate` service runs the standalone migration application from the backend image. Compose waits for it to exit successfully before starting the backend. When deploying outside Compose, run one migrator per database before starting the backend replicas. For local development, `just dev` runs migrations automatically and `just migrate` applies them to an already running ClickHouse instance. ClickHouse and JetStream data are stored in named volumes. If readiness fails, inspect the service logs.

```sh
docker compose --env-file /srv/cargowatch/installation.env -f deploy/compose.yaml logs --tail=100 migrate cargowatch clickhouse broker
```

For an external ClickHouse server, configure Keeper with quorum reads and a `keeper_map_path_prefix`. All backends of an installation use the same logical database and Keeper namespace. Give independent installations distinct database names when they share Keeper. Back up and restore ClickHouse data and Keeper state together because the shared counters and registry are part of the installation state. [ClickHouse Keeper](https://clickhouse.com/clickhouse/keeper)

For an external Kafka cluster, set `CARGOWATCH_BROKER_TYPE=kafka` and supply its bootstrap addresses in `CARGOWATCH_BROKER_URL` as comma-separated `host:port` pairs. Pass Kafka TLS or SASL settings through `CARGOWATCH_RUNTIME_ENV_FILE`. The stock Compose file still starts the bundled NATS service. [Broker settings](../internal/config/broker.go)

## Register the first cluster and agent

Issue a client certificate with exactly one URI SAN, `urn:cargowatch:agent:<agent-uuid>`, using a canonical, nonzero UUID. Use a certificate chain trusted by the backend's `ca.crt` and a distinct agent identity for each monitored cluster.

Open `https://cargowatch.example.com/auth/login` and sign in as an installation administrator. CargoWatch redirects to `/v1/me`. From the browser console on that page, run the requests below. The browser sends the CargoWatch session cookie with same-origin requests. Replace the example agent UUID with the UUID from the certificate.

```js
const agentId = "b90e6bf3-bb7f-480a-a8e0-412880ad8c05";
const clusterResponse = await fetch("/v1/clusters", {
  method: "POST",
  headers: { "Content-Type": "application/json" },
  body: JSON.stringify({ name: "staging" }),
});
if (clusterResponse.status !== 201) {
  throw new Error(await clusterResponse.text());
}
const { id: clusterId } = await clusterResponse.json();
console.log("Cluster UUID", clusterId);

const agentResponse = await fetch(`/v1/clusters/${clusterId}/agents/${agentId}`, {
  method: "PUT",
});
if (agentResponse.status !== 204) {
  throw new Error(await agentResponse.text());
}
```

Save the cluster UUID. To retry agent registration for that cluster, repeat the `PUT` with the saved UUID.

## Install CargoAgent and verify delivery

Use a Kubernetes context for the monitored cluster and an agent image that its Linux worker nodes can pull. In the command below, `server-ca.crt` verifies the backend's gRPC certificate. `agent-chain.crt` and `agent.key` are the client certificate chain and key for the registered agent.

```sh
kubectl create namespace cargowatch
kubectl -n cargowatch create secret generic cargowatch-ingest-tls \
  --from-file=ca.crt=server-ca.crt \
  --from-file=tls.crt=agent-chain.crt \
  --from-file=tls.key=agent.key
```

Run Helm from a [CargoAgent checkout](https://github.com/n0kk23/cargoagent). This example enables image observations from Pod status. For Tetragon, Hubble, and other sources, follow the collector setup in CargoAgent.

```sh
helm upgrade --install cargowatch-agent ./deploy/kubernetes/cargowatch-agent \
  --namespace cargowatch \
  --set-string image=registry.example.com/cargowatch-agent:VERSION \
  --set-string endpoint=https://ingest.example.com:9090 \
  --set-string tlsSecretName=cargowatch-ingest-tls \
  --set tetragon.enabled=false \
  --set imageObservations.enabled=true

kubectl -n cargowatch rollout status daemonset/cargowatch-agent --timeout=120s
```

In the signed-in browser, open `/v1/clusters`. Check the cluster's `agentSources` for a fresh Ready report and `sourceProgress` for a `lastProcessedBatchAt` timestamp after events arrive. Ready confirms that a collector reported in. A processing timestamp confirms that the backend processed a batch from that source. To inspect the stored image events, open `/v1/images/events?cluster_id=<cluster-uuid>`.

## Enable metrics and alerts

Set these switches in the backend runtime environment and restart the backend. For installation Compose, use the file referenced by `CARGOWATCH_RUNTIME_ENV_FILE`. Use the same values on every backend replica.

| Setting | Default | When set to `true` |
| --- | --- | --- |
| `CARGOWATCH_METRICS_ENABLED` | `false` | Collects Prometheus metrics and exposes them at `/metrics`. The endpoint is outside OIDC authentication. Restrict access to your monitoring network. |
| `CARGOWATCH_ALERTS_ENABLED` | `false` | Runs detection on processed event batches and enables the alert and rule management APIs. |

The backend continues to ingest and store source events with alerts disabled. Existing alerts and settings remain in ClickHouse. Enabling alerts resumes detection for batches processed from that point forward.

## Deliver alerts through Alertmanager

With `CARGOWATCH_ALERTS_ENABLED=true`, set `CARGOWATCH_ALERTMANAGER_URL` to the base URL of your Alertmanager, for example `https://alerts.example.com/alertmanager`. CargoWatch appends `/api/v2/alerts` to the base path. Set `CARGOWATCH_ALERTMANAGER_CHANNELS` to the comma-separated channel IDs operators may select, for example `security-email,secops-telegram,incident-webhook`. Allowed IDs use lowercase DNS label syntax. Delivery requires both a URL and at least one channel. [Alertmanager Alerts API](https://github.com/prometheus/alertmanager/blob/main/docs/alerts_api.md)

Use HTTPS with a certificate trusted by the backend. For basic authentication, supply `CARGOWATCH_ALERTMANAGER_USERNAME` and `CARGOWATCH_ALERTMANAGER_PASSWORD`. For a proxy that accepts bearer authentication, supply `CARGOWATCH_ALERTMANAGER_BEARER_TOKEN`. Supply credentials through the deployment's secret store or a restricted runtime env file.

| Optional setting | Default | Purpose |
| --- | --- | --- |
| `CARGOWATCH_ALERTMANAGER_TIMEOUT` | `5s` | Deadline for each HTTP request. |
| `CARGOWATCH_ALERTMANAGER_POLL_INTERVAL` | `10s` | Time between checks when caught up, and before retrying errors. |
| `CARGOWATCH_ALERTMANAGER_BATCH_SIZE` | `100` | Maximum alerts per request. |
| `CARGOWATCH_ALERTMANAGER_ACTIVE_FOR` | `5m` | Time a detection stays firing in Alertmanager after a POST. Set it longer than the request timeout and allow time for grouping and notification delivery. |

CargoWatch reads stored detections from ClickHouse and records delivery after Alertmanager returns a successful HTTP status. An alert is sent only when a saved route matches its cluster, rule and namespace. An alert must have a version newer than the route and an event time at or after route creation, so an existing backlog or replay of older events stays in ClickHouse. Routes inherit the installation’s Alertmanager endpoint. If Alertmanager is unavailable, pending detections remain in ClickHouse and delivery resumes after recovery, including after a CargoWatch restart, for routes that still match. Overlapping routes to the same channel produce one delivery per alert and channel. An HTTP success confirms API acceptance. Receiver errors, silences and the loss of an accepted alert after an Alertmanager restart are handled on the Alertmanager side. CargoWatch sends each detection as a discrete notification and stops posting it after recording acceptance. Replicas can retry the same alert using the same label set. Point all replicas at the same logical Alertmanager service.

### Configure routing

Add a child route to the existing Alertmanager configuration and append the receivers below. Replace the example recipient addresses and chat ID. CargoWatch sends the chosen channel as the `channel` label. Alertmanager maps that label to a receiver. Choose the cluster, namespace and rule in the CargoWatch route. The `group_by` keys collect detections going to the same channel for a rule and cluster. Configure `group_wait` and `group_interval` to fit within the firing lifetime and keep `repeat_interval` longer than that lifetime for one notification per group. [Alertmanager configuration](https://prometheus.io/docs/alerting/latest/configuration/)

```yaml
# Append this child under route.routes.
- matchers: ['service="cargowatch"']
  receiver: cargowatch-unrouted
  group_by: [cluster_id, alertname, channel]
  group_wait: 10s
  group_interval: 30s
  repeat_interval: 4h
  routes:
    - matchers: ['alertname="CargoWatchTest"']
      receiver: cargowatch-webhook
    - matchers: ['channel="security-email"']
      receiver: cargowatch-email
    - matchers: ['channel="secops-telegram"']
      receiver: cargowatch-telegram
    - matchers: ['channel="incident-webhook"']
      receiver: cargowatch-webhook
```

```yaml
# Append these entries under receivers.
- name: cargowatch-unrouted
- name: cargowatch-email
  email_configs:
    - to: security@example.com
      from: alertmanager@example.com
      smarthost: smtp.example.com:587
      auth_username: alertmanager@example.com
      auth_password_file: /run/secrets/alertmanager-smtp-password
      require_tls: true
      send_resolved: false
- name: cargowatch-telegram
  telegram_configs:
    - bot_token_file: /run/secrets/alertmanager-telegram-token
      chat_id: -1001234567890
      send_resolved: false
- name: cargowatch-webhook
  webhook_configs:
    - url_file: /run/secrets/alertmanager-webhook-url
      send_resolved: false
```

### Verify notification delivery

After reloading Alertmanager, send a test alert directly to its Alerts API. Use the configured base URL, including any path prefix, and provide the authentication required by your Alertmanager endpoint.

```sh
curl --fail-with-body \
  --header 'Content-Type: application/json' \
  --data '[{"labels":{"alertname":"CargoWatchTest","service":"cargowatch"},"annotations":{"summary":"CargoWatch notification check"}}]' \
  https://alerts.example.com/alertmanager/api/v2/alerts
```

Check that the alert appears in Alertmanager and arrives at the configured receiver. For a failed request, check the URL prefix, TLS trust and credentials. If Alertmanager accepts the alert but the receiver gets nothing, check route matchers, silences and the Alertmanager notification logs. Recurring `Alertmanager delivery failed, will retry` messages in the backend log indicate that reading pending alerts, posting them or recording acceptance failed.

### Manage rules and routes through REST

The default installation administrator and cluster operator roles have `alerts.manageSettings`. A namespace-scoped assignment can manage routes only within its namespace. Changing detection rules requires cluster-wide permission. The endpoints use the same session and `cluster_id` query parameter as the event API.

| Operation | Endpoint and payload |
| --- | --- |
| List rules and effective settings | `GET /v1/detection-rules?cluster_id=<uuid>` |
| Enable or disable a built-in rule | `PUT /v1/detection-rules/<ruleId>?cluster_id=<uuid>` with `{"enabled": false}` or `{"enabled": true}` |
| List available channel IDs | `GET /v1/alert-channels?cluster_id=<uuid>` |
| List or create routes | `GET` or `POST /v1/alert-routes?cluster_id=<uuid>`. For POST send `{"ruleId":"accepted-pods-exec","channel":"secops-telegram"}`. |
| Delete a route | `DELETE /v1/alert-routes/<routeId>?cluster_id=<uuid>` |

Add `&namespace=production` to list, create or delete routes for that exact namespace, or to list channels with a namespace-scoped assignment. Without a namespace, routes cover the entire cluster, including detections without a namespace. Create one route per destination. Deleting a route prevents future sends through that route. A batch already picked up by a delivery worker may still be posted.

Changes to rule switches become visible to new batches without a backend restart. The effective rule list includes file-based CEL rules with `configurable: false`. They can be routed through the same API and continue to be managed in the deployment YAML. Disabling a built-in rule stops future detections while preserving its stored alerts and source events.
