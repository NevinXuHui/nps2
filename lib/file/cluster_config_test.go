package file

import (
	"encoding/json"
	"testing"
)

// A runtime sample must never turn into a shared configuration update.
func TestClusterConfigExcludesRuntimeAndNestedCredentials(t *testing.T) {
	c := &Client{Id: 7, VerifyKey: "client-key", WebPassword: "login-password", Addr: "192.0.2.3", IsConnect: true,
		Version: "0.34.10", Flow: &Flow{InletFlow: 55, ExportFlow: 66, FlowLimit: 100}}
	b, err := ClusterConfig("clients", c)
	if err != nil { t.Fatal(err) }
	var config map[string]json.RawMessage
	if err := json.Unmarshal(b, &config); err != nil { t.Fatal(err) }
	for _, key := range []string{"Addr", "IsConnect", "Version", "ConnectionHistory", "InletFlow", "ExportFlow", "Revision", "Node"} {
		if _, ok := config[key]; ok { t.Fatalf("runtime field persisted: %s", key) }
	}
	var flow map[string]any
	if err := json.Unmarshal(config["Flow"], &flow); err != nil { t.Fatal(err) }
	if len(flow) != 2 || flow["FlowLimit"] != float64(100) { t.Fatalf("flow config lost or counters leaked: %v", flow) }
	tunnel := &Tunnel{Id: 9, Client: c, Port: 1234, Mode: "tcp", Status: true, RunStatus: true, Flow: &Flow{InletFlow: 99}}
	b, err = ClusterConfig("tasks", tunnel)
	if err != nil { t.Fatal(err) }
	if err := json.Unmarshal(b, &config); err != nil { t.Fatal(err) }
	var ref map[string]any
	if err := json.Unmarshal(config["Client"], &ref); err != nil { t.Fatal(err) }
	if len(ref) != 1 || ref["Id"] != float64(7) { t.Fatalf("nested client must be ID only: %v", ref) }
	if _, ok := config["RunStatus"]; ok { t.Fatal("listener runtime persisted as desired config") }
}

func TestClusterConfigKeepsLocalProxyReferenceAndNodeGlobals(t *testing.T) {
	h := &Host{Id: 3, Host: "example.test", Client: &Client{Id: -1}, Target: &Target{TargetStr: "127.0.0.1:8080"}}
	b, err := ClusterConfig("hosts", h)
	if err != nil { t.Fatal(err) }
	var config struct { Client struct { Id int }; Target *Target }
	if err := json.Unmarshal(b, &config); err != nil { t.Fatal(err) }
	if config.Client.Id != -1 || config.Target.TargetStr != "127.0.0.1:8080" { t.Fatal("local proxy relationship changed") }
	b, err = ClusterConfig("global", &Glob{MaxConn: 20, InletFlow: 123, ExportFlow: 456})
	if err != nil { t.Fatal(err) }
	var global map[string]any
	if err := json.Unmarshal(b, &global); err != nil { t.Fatal(err) }
	if global["MaxConn"] != float64(20) { t.Fatal("node limit lost") }
	if _, ok := global["InletFlow"]; ok { t.Fatal("node counter entered shared global config") }
}
