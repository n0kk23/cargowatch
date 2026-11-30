package tetragon

import (
	"errors"

	"github.com/cilium/tetragon/api/v1/tetragon"

	"cargowatch/internal/event/process"
)

func containerProcessEvent(source *tetragon.GetEventsResponse, clusterID string) (*process.Event, error) {
	var sourceProcess *tetragon.Process
	record := process.Event{ClusterID: clusterID, Node: source.GetNodeName()}
	switch event := source.GetEvent().(type) {
	case *tetragon.GetEventsResponse_ProcessExec:
		sourceProcess = event.ProcessExec.GetProcess()
		record.Type = process.Exec
	case *tetragon.GetEventsResponse_ProcessExit:
		sourceProcess = event.ProcessExit.GetProcess()
		record.Type = process.Exit
		status := event.ProcessExit.GetStatus()
		record.ExitStatus = &status
		record.ExitSignal = event.ProcessExit.GetSignal()
	default:
		return nil, nil
	}
	if sourceProcess == nil {
		return nil, errors.New("process metadata is missing")
	}
	pod := sourceProcess.GetPod()
	if pod == nil || pod.GetNamespace() == "" || pod.GetName() == "" {
		return nil, nil
	}

	timestamp := source.GetTime()
	if record.Node == "" || sourceProcess.GetExecId() == "" || timestamp == nil || timestamp.CheckValid() != nil {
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
		record.ContainerID = sourceProcess.GetDocker()
	}
	record.ContainerImage = container.GetImage().GetName()

	record.ExecID = sourceProcess.GetExecId()
	record.ParentExecID = sourceProcess.GetParentExecId()
	record.Binary = sourceProcess.GetBinary()
	if pid := sourceProcess.GetPid(); pid != nil {
		record.PID = &pid.Value
	}
	if uid := sourceProcess.GetUid(); uid != nil {
		record.UID = &uid.Value
	}
	if start := sourceProcess.GetStartTime(); start != nil && start.CheckValid() == nil {
		value := start.AsTime()
		record.StartedAt = &value
	}
	return &record, nil
}
