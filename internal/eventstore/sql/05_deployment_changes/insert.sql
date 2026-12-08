INSERT INTO cargowatch_deployment_changes
    (cluster_id, namespace, deployment, created_us, deployment_uid, generation, previous_generation, payload)
VALUES (?, ?, ?, ?, ?, ?, ?, ?)
