package file

import (
	"encoding/json"
	"errors"
)

// ClusterConfig contains durable settings only. Runtime state is stored per node.
func ClusterConfig(kind string, value any) ([]byte, error) {
	if kind != "clients" && kind != "tasks" && kind != "hosts" && kind != "global" {
		return nil, errors.New("invalid cluster object kind")
	}
	if task, ok := value.(*Tunnel); ok {
		value = task.Clone()
	}
	b, err := json.Marshal(value)
	if err != nil {
		return nil, errors.New("cannot encode cluster configuration")
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(b, &fields); err != nil || fields == nil {
		return nil, errors.New("cluster configuration must be an object")
	}
	for _, key := range []string{"Node", "Revision", "Nodes", "ApplyError", "AppliedRevision", "NowConn", "RunStatus", "WaitingClient", "HealthNextTime", "HealthMap", "HealthRemoveArr"} {
		delete(fields, key)
	}
	if kind == "clients" {
		for _, key := range []string{"Addr", "LocalAddr", "IsConnect", "Version", "Mode", "Rate", "InletFlow", "ExportFlow", "LastOnlineTime", "ConnectionHistory"} {
			delete(fields, key)
		}
	}
	if kind == "global" {
		delete(fields, "InletFlow")
		delete(fields, "ExportFlow")
	}
	if flow, ok := fields["Flow"]; ok && string(flow) != "null" {
		var settings map[string]json.RawMessage
		if err := json.Unmarshal(flow, &settings); err != nil {
			return nil, err
		}
		for key := range settings {
			if key != "FlowLimit" && key != "TimeLimit" {
				delete(settings, key)
			}
		}
		fields["Flow"], err = json.Marshal(settings)
		if err != nil {
			return nil, err
		}
	}
	if kind == "tasks" || kind == "hosts" {
		var client struct{ Id int }
		if err := json.Unmarshal(fields["Client"], &client); err != nil || client.Id == 0 {
			return nil, errors.New("cluster resource requires a client")
		}
		fields["Client"], _ = json.Marshal(client)
	}
	return json.Marshal(fields)
}
