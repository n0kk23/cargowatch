# CargoWatch

CargoWatch is a self-hosted SIEM backend for Kubernetes. It brings audit and runtime activity from multiple clusters into one place so security teams can detect suspicious activity and investigate what happened.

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

1. [CargoAgent](https://github.com/n0kk23/cargoagent) runs in monitored clusters and sends batches of audit and runtime events over gRPC with mutual TLS. CargoWatch verifies the agent certificate and uses the agent registry to identify the source cluster.
2. CargoWatch queues accepted batches in NATS JetStream or Apache Kafka. The Go backend processes them asynchronously, normalizes events, evaluates detection rules, and stores events and alerts in ClickHouse.
3. Analysts use the REST API to investigate events and review alerts. CargoWatch uses OIDC for sign-in and applies role permissions at the installation, cluster, or namespace level.

CargoWatch can monitor multiple clusters from outside Kubernetes. The backend, broker, and ClickHouse run on the operator's infrastructure. ClickHouse Keeper coordinates changes to shared installation state.

[Deployment guide](docs/deployment.md)
