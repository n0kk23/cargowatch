ALTER TABLE kubernetes_clusters UPDATE
    version = version + 1 + throwIf(is_deleted OR version != {expected_version:Int64}, 'cluster changed'),
    is_enabled = {is_enabled:Bool},
    is_deleted = {is_deleted:Bool},
    updated_at = greatest(updated_at, now('UTC'))
WHERE id = {id:String}
