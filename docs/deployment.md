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
