package runtimeevent

import (
	"errors"

	"github.com/cilium/tetragon/api/v1/tetragon"
)

func recordFromTetragon(source *tetragon.GetEventsResponse, clusterID string) (*ProcessEvent, error) {
	var process *tetragon.Process
	record := ProcessEvent{ClusterID: clusterID, Node: source.GetNodeName()}
	switch event := source.GetEvent().(type) {
	case *tetragon.GetEventsResponse_ProcessExec:
		process = event.ProcessExec.GetProcess()
		record.Type = ProcessExec
	case *tetragon.GetEventsResponse_ProcessExit:
		process = event.ProcessExit.GetProcess()
		record.Type = ProcessExit
		status := event.ProcessExit.GetStatus()
		record.ExitStatus = &status
		record.ExitSignal = event.ProcessExit.GetSignal()
	default:
		return nil, nil
	}
	if process == nil {
		return nil, errors.New("process metadata is missing")
	}
	pod := process.GetPod()
	if pod == nil || pod.GetNamespace() == "" || pod.GetName() == "" {
		return nil, nil
	}

	timestamp := source.GetTime()
	if record.Node == "" || process.GetExecId() == "" || timestamp == nil || timestamp.CheckValid() != nil {
		return nil, errors.New("node, exec ID or event time is missing or invalid")
	}

	container := pod.GetContainer()
	record.OccurredAt = timestamp.AsTime()
	record.Namespace = pod.GetNamespace()
	record.Pod = pod.GetName()
	record.PodUID = pod.GetUid()
	record.Container = container.GetName()
	record.ContainerID = container.GetId()
	if record.ContainerID == "" {
		record.ContainerID = process.GetDocker()
	}
	record.ContainerImage = container.GetImage().GetName()

	record.ExecID = process.GetExecId()
	record.ParentExecID = process.GetParentExecId()
	record.Binary = process.GetBinary()
	if pid := process.GetPid(); pid != nil {
		record.PID = &pid.Value
	}
	if uid := process.GetUid(); uid != nil {
		record.UID = &uid.Value
	}
	if start := process.GetStartTime(); start != nil && start.CheckValid() == nil {
		value := start.AsTime()
		record.StartedAt = &value
	}
	return &record, nil
}
