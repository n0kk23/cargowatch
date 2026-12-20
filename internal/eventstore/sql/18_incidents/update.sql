ALTER TABLE incidents UPDATE
    updated_us = {updated_us:Int64} + throwIf(revision != {expected:String}, 'incident changed'),
    revision = {revision:String},
    status = {status:String},
    severity = {severity:String},
    assignee = {assignee:String},
    title = {title:String},
    summary = {summary:String}
WHERE key = {key:String}
