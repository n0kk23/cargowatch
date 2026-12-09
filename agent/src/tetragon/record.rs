use serde_json::Value;

pub(super) fn select(line: &[u8]) -> Option<Vec<u8>> {
    let mut event: Value = serde_json::from_slice(line)
        .inspect_err(|_| tracing::warn!("Invalid JSON in Tetragon export"))
        .ok()?;
    let event = event.as_object_mut()?;
    let kind = ["process_exec", "processExec", "process_exit", "processExit"]
        .into_iter()
        .find(|kind| event.contains_key(*kind))?;
    event.retain(|key, value| {
        key == kind
            || (matches!(key.as_str(), "node_name" | "nodeName" | "time") && value.is_string())
    });

    let details = event.get_mut(kind)?.as_object_mut()?;
    details.retain(|key, value| {
        key == "process"
            || (matches!(kind, "process_exit" | "processExit")
                && ((key == "status" && value.is_number())
                    || (key == "signal" && value.is_string())))
    });
    let process = details.get_mut("process")?.as_object_mut()?;
    let pod = process.get_mut("pod")?.as_object_mut()?;
    for field in ["namespace", "name"] {
        if pod.get(field)?.as_str()?.is_empty() {
            return None;
        }
    }
    pod.retain(|key, value| {
        (key == "container" && value.is_object())
            || (matches!(key.as_str(), "namespace" | "name" | "uid") && value.is_string())
    });
    if let Some(container) = pod.get_mut("container").and_then(Value::as_object_mut) {
        container.retain(|key, value| {
            (key == "image" && value.is_object())
                || (matches!(key.as_str(), "name" | "id") && value.is_string())
        });
        if let Some(image) = container.get_mut("image").and_then(Value::as_object_mut) {
            image.retain(|key, value| key == "name" && value.is_string());
        }
    }
    process.retain(|key, value| match key.as_str() {
        "pod" => true,
        "pid" | "uid" => value.is_number(),
        "exec_id" | "execId" | "parent_exec_id" | "parentExecId" | "binary" | "docker"
        | "start_time" | "startTime" => value.is_string(),
        _ => false,
    });

    Some(serde_json::to_vec(event).expect("a parsed JSON object can be serialized"))
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn keeps_only_fields_used_by_the_process_normalizer() {
        for (kind, node, exec_id) in [
            ("process_exec", "node_name", "exec_id"),
            ("processExit", "nodeName", "execId"),
        ] {
            let data = json!({
                (node): "worker-a",
                "time": "2026-12-09T07:00:00Z",
                (kind): {
                    "process": {
                        (exec_id): "exec-a", "arguments": "sensitive",
                        "pod": {
                            "name": "test", "namespace": "default", "pod_labels": {"app": "sensitive"},
                            "container": {"name": "test", "image": {"name": "image:tag", "id": "ignored"}},
                        },
                    },
                    "parent": {"arguments": "sensitive"},
                    "status": 7,
                }
            });
            let selected = select(&serde_json::to_vec(&data).unwrap()).unwrap();
            let mut expected = json!({
                (node): "worker-a",
                "time": "2026-12-09T07:00:00Z",
                (kind): {"process": {
                    (exec_id): "exec-a",
                    "pod": {"name": "test", "namespace": "default",
                        "container": {"name": "test", "image": {"name": "image:tag"}}},
                }},
            });
            if kind == "processExit" {
                expected[kind]["status"] = json!(7);
            }
            assert_eq!(
                serde_json::from_slice::<Value>(&selected).unwrap(),
                expected
            );
        }
    }

    #[test]
    fn filters_unrelated_and_host_events() {
        assert!(select(br#"{"process_kprobe":{}}"#).is_none());
        assert!(select(br#"{"process_exec":{"process":{"exec_id":"host"}}}"#).is_none());
    }
}
