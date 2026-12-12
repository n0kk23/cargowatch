INSERT INTO cargowatch_network_flows
    (cluster_id, observed_us, flow_id, source_namespace, source_pod,
     destination_namespace, destination_pod, protocol, verdict, payload)
VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
