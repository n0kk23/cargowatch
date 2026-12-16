ALTER TABLE alert_statuses UPDATE
    version = version + 1 + throwIf(status != {expected_status:String}, 'alert status changed'),
    status = {status:String},
    changed_us = {changed_us:Int64},
    actor = {actor:String}
WHERE key = {key:String}
