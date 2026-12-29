# Deploy CargoWatch

Run CargoWatch on your own infrastructure using a prebuilt image or a build from source. Your deployment defines the ClickHouse with Keeper, NATS JetStream or Kafka, and OIDC services, as well as network routing, certificates, replica count and resource limits. CargoAgent connects the monitored Kubernetes cluster. The backend can run on a container host, in Kubernetes, or directly on a host.

## Get CargoWatch

Set `image` to the image reference you will use for the migrator and backend. Pull a prebuilt image from your registry.

```sh
image=registry.example.com/cargowatch-backend:VERSION
docker pull "$image"
```

To build the image yourself, check out the source version you want to deploy and build under your chosen image reference.

```sh
docker build -t "$image" .
```

The default target uses Distroless. Use `--target debian` for the diagnostic image with a shell. For a multi-host installation, make your image available to each host through your registry.

To run binaries directly, use the Go toolchain specified in [go.mod](../go.mod) and build from the same checkout.

```sh
go build -mod=readonly -o bin/cargowatch ./cmd/cargowatch
go build -mod=readonly -o bin/cargowatch-migrate ./deploy/migrate
```

Run the binaries from your service directory with the installation environment. Both binaries also load `.env` from their working directory. Use the repository's `.env` and Compose for local development.

## Configure dependencies and endpoints

- Prepare a fresh ClickHouse database with Keeper and a reachable JetStream or Kafka endpoint. Give all replicas in one installation access to the same logical database, Keeper and broker. On a shared broker, use a unique `CARGOWATCH_BROKER_NAMESPACE` per installation and set it consistently across its replicas.
- Choose a public HTTPS origin for the REST API, such as `https://cargowatch.example.com`. Configure HTTPS termination and forward requests to the backend HTTP listener with the original HTTP host. The backend HTTP listener is set with `-listen`. Its default is `0.0.0.0:8080` in the image and `127.0.0.1:8080` for a standalone binary.
- Choose an ingest address reachable from the monitored clusters, such as `ingest.example.com:9090`. Set the backend gRPC listener with `CARGOWATCH_GRPC_ADDR`. Use TCP passthrough on any intervening load balancer so CargoWatch receives the agent's client certificate.
- In Keycloak, create an OpenID Connect client named `cargowatch` with **Standard flow** enabled. Register `https://cargowatch.example.com/auth/callback` as the valid redirect URI. For a confidential client, enable **Client authentication** and save the client secret. [Keycloak Server Administration Guide](https://www.keycloak.org/docs/latest/server_admin/index.html)
- On the client or an assigned default client scope, add a **Group Membership** mapper with token claim name `cargowatch_groups` and **Add to ID token** enabled. Add the initial operator to an administrator group and use the exact value from the claim, including the leading slash if the mapper emits full group paths. The backend and users' browsers must be able to reach the realm issuer. [Keycloak Group Membership mapper](https://www.keycloak.org/admin-api/protocol-mappers#group-membership)

Configure Keeper with quorum reads and a `keeper_map_path_prefix`. All backends of an installation use the same logical database and Keeper namespace. Give independent installations distinct database names when they share Keeper. Back up and restore ClickHouse data and Keeper state together because the shared counters and registry are part of the installation state. [ClickHouse Keeper](https://clickhouse.com/clickhouse/keeper)

## Configure the backend

Place the following PEM files in a dedicated directory such as `/srv/cargowatch/tls`. The container runs as UID 65532 and must be able to traverse the directory and read the files. Restrict access to the server private key.

| File | Contents |
| --- | --- |
| `server.crt` | Server certificate and intermediate chain. The certificate must cover the ingest hostname used by agents. |
| `server.key` | Private key for the server certificate. |
| `ca.crt` | CA bundle that CargoWatch uses to verify agent client certificates. |

Supply the endpoints and credentials through your deployment environment and secret store, or use a restricted env file such as `/srv/cargowatch/installation.env` for Docker. URL-encode reserved characters in the DSN credentials. For a confidential OIDC client, supply `CARGOWATCH_OIDC_CLIENT_SECRET`.

```dotenv
CARGOWATCH_CLICKHOUSE_DSN=clickhouse://cargowatch:replace-with-your-password@clickhouse.example.com:9000/cargowatch
CARGOWATCH_BROKER_TYPE=nats
CARGOWATCH_BROKER_URL=nats://jetstream.example.com:4222
CARGOWATCH_GRPC_ADDR=0.0.0.0:9090
CARGOWATCH_TLS_DIR=/etc/cargowatch/tls
CARGOWATCH_PUBLIC_URL=https://cargowatch.example.com
CARGOWATCH_OIDC_ISSUER=https://sso.example.com/realms/platform
CARGOWATCH_OIDC_CLIENT_ID=cargowatch
CARGOWATCH_OIDC_ADMIN_GROUP=/CargoWatch/Admins
```

The migrator uses `CARGOWATCH_CLICKHOUSE_DSN`. Run one migrator per database before starting any backend replicas, and wait for it to complete successfully. Use the same version of both binaries and serialize migration runs against the same database. The migrator accepts `-timeout` to set its execution deadline. OIDC is enabled by default.

## Run on a Docker host

This example publishes HTTP on loopback for a local reverse proxy and exposes the gRPC listener. Choose host bindings, container network, and port mappings that suit your deployment.

```sh
docker run --rm --env-file /srv/cargowatch/installation.env \
  --entrypoint /usr/local/bin/cargowatch-migrate "$image"
```

After the migrator exits successfully, start the backend.

```sh
docker run -d --name cargowatch --restart unless-stopped \
  --env-file /srv/cargowatch/installation.env \
  --mount type=bind,src=/srv/cargowatch/tls,dst=/etc/cargowatch/tls,readonly \
  -p 127.0.0.1:8080:8080 -p 9090:9090 "$image"
curl --fail --silent --show-error --retry 10 --retry-connrefused http://127.0.0.1:8080/readyz
```

## Set broker policy

CargoWatch prepares missing ingest resources at startup. You can provision them ahead of time to set replication, retention and capacity according to your broker policy.

- **Kafka.** Set `CARGOWATCH_BROKER_TYPE=kafka` and supply the bootstrap addresses in `CARGOWATCH_BROKER_URL` as comma-separated `host:port` pairs. Pass Kafka TLS or SASL settings as environment variables. Mount any files they reference read-only. CargoWatch uses `cargowatch.ingest.v1` and `cargowatch.ingest.quarantine.v1` with `.NAMESPACE` appended when configured. Use a delete retention policy because multiple distinct batches share the same cluster key. For newly created topics, Kafka supplies the partition count and replication factor. For existing topics, set retention through your broker configuration or explicitly override it with `CARGOWATCH_KAFKA_INGEST_RETENTION` and `CARGOWATCH_KAFKA_QUARANTINE_RETENTION`. Ingest processing runs on one consumer per partition, so more backend replicas alone do not increase parallelism on a single partition.
- **JetStream.** CargoWatch uses `CARGOWATCH_INGEST_V1` and `CARGOWATCH_INGEST_QUARANTINE_V1`, with `_NAMESPACE` appended when configured. Both streams require file storage and publish acknowledgments. The ingest stream uses WorkQueue retention, a positive duplicate window and subject `cargowatch.ingest.v1.*.*`. With a namespace use `cargowatch.ingest.v1.NAMESPACE.*.*`. The quarantine stream uses Limits retention and subject `cargowatch.ingest-quarantine.v1.*` or `cargowatch.ingest-quarantine.v1.NAMESPACE.*`. Set stream replication and storage policy on the broker. The optional `CARGOWATCH_BROKER_STREAM_MAX_BYTES` and `CARGOWATCH_BROKER_DUPLICATE_WINDOW` override the ingest stream settings when supplied.

[Broker settings](../internal/config/broker.go)

## Run in Kubernetes

Configure the workload and its dependencies in your own deployment configuration.

- **Migration.** A Job can run `/usr/local/bin/cargowatch-migrate` from the same image as the backend. Set a single completion and ensure any prior attempt has exited before running another against the same database. Wait for success before rolling out the backend.
- **Scale and placement.** Set `spec.replicas` in your Deployment to the count you need, for example `1` or `5`, or let a HorizontalPodAutoscaler manage it. Set requests and limits, placement constraints, rollout strategy and any PodDisruptionBudget according to your availability and capacity requirements. [Kubernetes Deployment](https://kubernetes.io/docs/concepts/workloads/controllers/deployment/)
- **Configuration and access.** Inject the runtime environment and mount the PEM files read-only at `CARGOWATCH_TLS_DIR`. Make the files readable by the container user. The backend uses HTTP and gRPC and needs no Kubernetes API access. Route HTTP and gRPC to the corresponding listeners. Use the public REST origin for `CARGOWATCH_PUBLIC_URL` and TCP passthrough for ingest.
- **Health and metrics.** Use `/healthz` for liveness and `/readyz` for readiness on the HTTP listener. When metrics are enabled, scrape each Pod directly to retain per-replica metrics.

During shutdown, the backend stops taking new HTTP connections and gRPC streams. The HTTP and gRPC shutdown budgets default to 10 and 5 seconds. Set the workload's termination grace period to cover the configured shutdown budgets and broker shutdown. Agents reconnect and resend batches for which they lack a receipt. Restart the backend to load updated startup settings and PEM files.

After a rollout or a Pod eviction, check both the deployment rollout status and the processing backlog. A gRPC receipt confirms that the broker accepted a batch. Check `sourceProgress` for persistence and, when metrics are enabled, watch `cargowatch_broker_lag_batches` return to its usual level. With Kafka, a replica can accept new batches while the consumer group reassigns a partition from a terminated Pod.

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

Set startup options in the backend environment. Use the same detection rules file and Alertmanager configuration on every replica.

| Setting | Default | Effect |
| --- | --- | --- |
| `CARGOWATCH_METRICS_ENABLED` | `false` | Set to `true` to collect Prometheus metrics and expose `/metrics`. The endpoint is outside OIDC authentication. Restrict access to your monitoring network. |
| `CARGOWATCH_ALERTS_ENABLED` | `false` | Seeds the installation's detection mode when the first replica starts against an uninitialized database. Subsequent starts use the value stored in ClickHouse. |

The backend validates `CARGOWATCH_METRICS_BROKER_TIMEOUT` when metrics are enabled.

After deployment, an installation administrator can read the current mode with `GET /v1/detection-mode` and change it with `PUT /v1/detection-mode` and a JSON body such as `{"enabled":true}`. The update returns HTTP 204. All replicas use the shared setting, and the change takes effect without a restart. When deploying this version over a running installation, keep the startup value consistent with the previous mode. Change the mode through the API after all replicas run the new version.

Each processing attempt reads the mode before handling a batch that supports detection. A batch already in progress uses the value it read, and a retry reads the current value. A failed read leaves the batch eligible for retry. Detection resumes on newly processed batches, including broker backlog. Previously acknowledged events remain available in history.

The backend continues to store events while detection is disabled. Alert history, status updates, and investigations remain available. Rule and notification route management and Alertmanager delivery follow the shared mode. Rule and Alertmanager configuration is loaded at startup so detection can be enabled at runtime.

## Deliver alerts through Alertmanager

Set `CARGOWATCH_ALERTMANAGER_URL` to the base URL of your Alertmanager, for example `https://alerts.example.com/alertmanager`. CargoWatch appends `/api/v2/alerts` to the base path. Set `CARGOWATCH_ALERTMANAGER_CHANNELS` to the comma-separated channel IDs operators may select, for example `security-email,secops-telegram,incident-webhook`. Allowed IDs use lowercase DNS label syntax. Delivery requires both a URL and at least one channel. [Alertmanager Alerts API](https://github.com/prometheus/alertmanager/blob/main/docs/alerts_api.md)

The backend validates Alertmanager settings at startup when the URL is set, regardless of the current detection mode.

Use HTTPS with a certificate trusted by the backend. For basic authentication, supply `CARGOWATCH_ALERTMANAGER_USERNAME` and `CARGOWATCH_ALERTMANAGER_PASSWORD`. For a proxy that accepts bearer authentication, supply `CARGOWATCH_ALERTMANAGER_BEARER_TOKEN`. Supply credentials through the deployment's secret store or a restricted runtime env file.

| Optional setting | Default | Purpose |
| --- | --- | --- |
| `CARGOWATCH_ALERTMANAGER_TIMEOUT` | `5s` | Deadline for each HTTP request. |
| `CARGOWATCH_ALERTMANAGER_POLL_INTERVAL` | `10s` | Time between checks when caught up, and before retrying errors. |
| `CARGOWATCH_ALERTMANAGER_BATCH_SIZE` | `100` | Maximum alerts per request. |
| `CARGOWATCH_ALERTMANAGER_ACTIVE_FOR` | `5m` | Time a detection stays firing in Alertmanager after a POST. Set it longer than the request timeout and allow time for grouping and notification delivery. |

CargoWatch reads stored detections from ClickHouse and records delivery after Alertmanager returns a successful HTTP status. An alert is sent only when a saved route matches its cluster, rule and namespace. An alert must have a version newer than the route and an event time at or after route creation, so an existing backlog or replay of older events stays in ClickHouse. Routes inherit the installation’s Alertmanager endpoint. If Alertmanager is unavailable, pending detections remain in ClickHouse and delivery resumes after recovery, including after a CargoWatch restart, for routes that still match. Overlapping routes to the same channel produce one delivery per alert and channel. An HTTP success confirms API acceptance. Receiver errors, silences and the loss of an accepted alert after an Alertmanager restart are handled on the Alertmanager side. CargoWatch sends each detection as a discrete notification and stops posting it after recording acceptance. Replicas can retry the same alert using the same label set. Point all replicas at the same logical Alertmanager service.

On HTTP 413, CargoWatch splits the request and confirms each smaller batch after acceptance. If the endpoint rejects a single alert with HTTP 413, that alert stays pending and can delay later alerts. Check the request body limit on Alertmanager and any proxy in front of it.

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

Changes to rule switches become visible to new batches without a backend restart. The effective rule list includes both deployment YAML and REST-managed CEL rules with `configurable: false` because the built-in switch endpoint does not edit them. Both kinds can be used in notification routes. Disabling a built-in rule stops future detections while preserving its stored alerts and source events.

### Manage custom CEL rules

Set `CARGOWATCH_OIDC_ADMIN_GROUP` to the exact group reported by the OIDC provider for the installation's initial administrators. The development realm includes `/CargoWatch/Admins`. Add the initial administrator to that group in Keycloak.

Administrators can bind groups to CargoWatch roles with `POST /v1/role-bindings` and manage the rights of each role through `GET /v1/roles` and `PUT /v1/roles/<role>/permissions`. The `admin` role includes `alerts.manageRules` by default. To delegate custom rules to `operator`, fetch its current permissions, add `alerts.manageRules` and send the complete list as the `permissions` array. A delegated user needs a cluster-wide assignment for the target cluster. Permission changes apply to open sessions. With authentication disabled, these endpoints follow the deployment's unauthenticated user API access.

| Operation | Endpoint |
| --- | --- |
| List custom rule definitions | `GET /v1/custom-detection-rules?cluster_id=<uuid>` |
| Create a custom rule | `POST /v1/custom-detection-rules?cluster_id=<uuid>` |
| Replace or disable a custom rule | `PUT /v1/custom-detection-rules/<ruleId>?cluster_id=<uuid>` |
| Preview a rule against stored events | `POST /v1/custom-detection-rules/preview?cluster_id=<uuid>` |

Create a rule with a display `name`, an event `source`, a boolean CEL `condition` and an `enabled` flag. On success, CargoWatch returns a generated UUID in `id`. Use that UUID in the PUT path, alert filters and notification routes. For example, send this JSON body to flag dropped traffic to the production namespace.

```json
{
  "name": "Dropped production traffic",
  "source": "hubble",
  "condition": "verdict == \"DROPPED\" && destinationNamespace == \"production\"",
  "enabled": true
}
```

Supported sources are `kubernetes_audit`, `tetragon`, `hubble` and `pod_security`. Custom rule names are editable. Renaming a rule preserves its UUID, existing alerts and notification routes. Built-in and deployment YAML rules retain their configured keys.

A PUT sends the full rule definition, with the ID fixed by the URL. To disable a rule, send its name, source and condition with `"enabled": false`. CargoWatch validates the CEL expression before saving it. Administrators can prepare rules while installation-wide detection is off. Every replica reads the latest definitions before evaluating a new batch. Updates affect future evaluations and preserve already stored alerts.

#### Preview a rule against history

Send `source`, `condition`, `from` and `through` to the preview endpoint. The range is inclusive. Use RFC3339 timestamps with up to microsecond precision. Add `namespace` to the query string to filter the preview. The caller needs `alerts.manageRules` for the cluster and `events.read` for the requested scope. When event access is limited to a namespace, only flows with both endpoints in that namespace are evaluated.

```json
{
  "source": "hubble",
  "condition": "verdict == \"DROPPED\"",
  "from": "2026-12-01T12:00:00Z",
  "through": "2026-12-01T13:00:00Z"
}
```

The result includes `scanned`, `matched`, `evaluationErrors`, `truncated`, `byNamespace` and up to five `examples` containing matching events and their keys. The empty namespace key groups cluster-level events and flows between namespaces. The scan starts with the newest events. `truncated` means there were additional events after the scan limit, so the counts describe the scanned subset. `evaluationErrors` counts events whose conditions could not be evaluated. Preview works with automatic detection disabled and creates no rules, alerts or notifications.

The defaults are a 24-hour window, at most 5,000 evaluated events and a five-second request budget. Set `CARGOWATCH_DETECTION_PREVIEW_MAX_WINDOW`, `CARGOWATCH_DETECTION_PREVIEW_MAX_EVENTS` and `CARGOWATCH_DETECTION_PREVIEW_TIMEOUT` to adjust these limits. A request that exceeds the timeout returns HTTP 503.
