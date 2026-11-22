package runtimeevent

import (
	"encoding/json"
	"strings"
	"testing"
)

func TestReadTetragonSelectsContainerProcesses(t *testing.T) {
	const payload = `{"node_name":"worker","time":"2026-11-21T15:01:00Z","process_exec":{"process":{"exec_id":"host"}}}
{"node_name":"worker","time":"2026-11-21T15:01:00Z","process_kprobe":{}}
{"node_name":"worker","time":"2026-11-21T15:01:00.123456789Z","process_exec":{"process":{"exec_id":"child","parent_exec_id":"parent","pid":42,"uid":0,"binary":"/bin/sh","arguments":"discard-me","start_time":"2026-11-21T15:01:00Z","pod":{"namespace":"demo","name":"app","uid":"pod-uid","container":{"id":"containerd://one","name":"service","image":{"name":"app:1"}}}}}}`

	records, err := ReadTetragon(strings.NewReader(payload), "demo-cluster", 4096)
	if err != nil {
		t.Fatal(err)
	}
	if len(records) != 1 {
		t.Fatalf("records = %d, want 1", len(records))
	}

	record := records[0]
	if record.Type != ProcessExec || record.ClusterID != "demo-cluster" || record.Node != "worker" ||
		record.Namespace != "demo" || record.Pod != "app" || record.PodUID != "pod-uid" ||
		record.Container != "service" || record.ContainerID != "containerd://one" || record.ContainerImage != "app:1" ||
		record.ExecID != "child" || record.ParentExecID != "parent" || record.Binary != "/bin/sh" ||
		record.PID == nil || *record.PID != 42 || record.UID == nil || *record.UID != 0 ||
		record.OccurredAt.Nanosecond() != 123456789 || record.StartedAt == nil || record.ExitStatus != nil {
		t.Fatalf("unexpected runtime record: %+v", record)
	}

	data, err := json.Marshal(record)
	if err != nil {
		t.Fatal(err)
	}
	if strings.Contains(string(data), "discard-me") {
		t.Fatal("raw process arguments leaked into the record")
	}
}
