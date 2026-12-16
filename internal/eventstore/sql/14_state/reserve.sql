SELECT generateSerialID(concat(currentDatabase(), ':cargowatch:state'), 1)
FROM numbers({version_count:UInt64})
