ALTER TABLE ingest_agents UPDATE
    version = version + 1 + throwIf(version != {expected_version:UInt64}, 'agent changed'),
    cluster_id = {cluster_id:String},
    is_enabled = true
WHERE agent_id = {agent_id:String}
