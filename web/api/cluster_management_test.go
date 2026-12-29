package api

import (
	"context"
	"encoding/json"
	"os"
	"os/exec"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/runenv"
	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/storage"
)

func TestClusterResourceApplyState(t *testing.T) {
	cases := []struct {
		revision, applied int64
		failure, want     string
	}{{12, 11, "", "pending"}, {12, 12, "", "applied"}, {12, 11, "could not bind", "failed"}}
	for _, c := range cases {
		row := tunnelRateRows([]*file.Tunnel{{Id: 1, Node: "b", Revision: c.revision, AppliedRevision: c.applied, ApplyError: c.failure, Flow: &file.Flow{}}})[0]
		data, _ := json.Marshal(row)
		var fields map[string]any
		_ = json.Unmarshal(data, &fields)
		if fields["ApplyState"] != c.want {
			t.Fatalf("state got %v want %s", fields["ApplyState"], c.want)
		}
		host := hostRateRows([]*file.Host{{Id: 1, Node: "b", Revision: c.revision, AppliedRevision: c.applied, ApplyError: c.failure, Flow: &file.Flow{}}})[0]
		data, _ = json.Marshal(host)
		_ = json.Unmarshal(data, &fields)
		if fields["ApplyState"] != c.want {
			t.Fatalf("host state got %v want %s", fields["ApplyState"], c.want)
		}
	}
}

type clusterSettingsBackend struct{ file.ClusterBackend }

func (clusterSettingsBackend) Snapshot() (cluster.Snapshot, error) { return cluster.Snapshot{}, nil }

func (clusterSettingsBackend) GetCommand(id int64) (cluster.Command, error) {
	return cluster.Command{ID: id, Node: "b", Kind: "clients", ObjectID: 1, State: "done", Payload: json.RawMessage(`{"password":"private-payload"}`)}, nil
}

type clusterSettingsContext struct{ liveContext }

func (c *clusterSettingsContext) RespondData(status int, _ string, _ []byte) { c.status = status }

func (*clusterSettingsContext) BaseContext() context.Context { return context.Background() }
func TestClusterDatabaseSettingsCannotBeChanged(t *testing.T) {
	if os.Getenv("NPS_WEB_API_CLUSTER_TEST") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestClusterDatabaseSettingsCannotBeChanged$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_WEB_API_CLUSTER_TEST=1")
		out, e := cmd.CombinedOutput()
		if e != nil {
			t.Fatalf("%v\n%s", e, out)
		}
		return
	}
	db := file.New(t.TempDir())
	if e := db.JsonDb.ConfigureCluster(clusterSettingsBackend{}, "a"); e != nil {
		t.Fatal(e)
	}
	t.Run("runtime rows remain detached while metadata refreshes", testClusterRowsSnapshotConcurrent)
	runenv.ConfPath = t.TempDir()
	settings := storage.Settings{Driver: "mysql", DSN: "cluster-user:private-database-password@tcp(127.0.0.1:3307)/cluster_data", Source: "env"}
	storage.SetActive(settings)
	cfg := &servercfg.Snapshot{Storage: servercfg.StorageConfig{Driver: settings.Driver, DSN: settings.DSN}}
	a := NewWithOptions(cfg, Options{Store: db, ConfigProvider: func() *servercfg.Snapshot { return cfg }})
	t.Run("read-only connection details", func(t *testing.T) {
		c := &clusterSettingsContext{}
		a.DatabaseConfig(c)
		data, err := json.Marshal(c.response)
		if err != nil || c.status != 200 {
			t.Fatalf("response: %d %v", c.status, err)
		}
		if strings.Contains(string(data), "private-database-password") || strings.Contains(string(data), "dsn") {
			t.Fatal("database credentials exposed")
		}
		var result struct {
			Cluster  bool                   `json:"cluster"`
			ReadOnly bool                   `json:"read_only"`
			Node     string                 `json:"node"`
			Active   storage.ConnectionView `json:"active"`
			Saved    storage.ConnectionView `json:"saved"`
		}
		if err = json.Unmarshal(data, &result); err != nil {
			t.Fatal(err)
		}
		if !result.Cluster || !result.ReadOnly || result.Node != "a" || result.Active.Host != "127.0.0.1" || result.Active.Port != 3307 || result.Active.Database != "cluster_data" || result.Active.Username != "cluster-user" || !result.Active.PasswordSet || result.Active.Editable || result.Saved.Editable {
			t.Fatalf("details: %+v", result)
		}
	})
	for _, save := range []bool{false, true} {
		c := &clusterSettingsContext{}
		a.configureDatabase(c, save)
		if c.status != 409 {
			t.Fatalf("cluster storage change must be rejected before configuration; got %d", c.status)
		}
	}
	for _, tc := range []struct {
		actor *Actor
		want  int
	}{{UserActor("other", []int{2}), 403}, {UserActor("owner", []int{1}), 200}} {
		c := &clusterSettingsContext{liveContext: liveContext{actor: tc.actor, rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: map[string]string{"command_id": "7"}}}}}
		a.ClusterCommandStatus(c)
		if c.status != tc.want {
			t.Fatalf("command ownership response %d want %d", c.status, tc.want)
		}
		payload, _ := json.Marshal(c.response)
		if strings.Contains(string(payload), "private-payload") {
			t.Fatal("command receipt exposed payload")
		}
	}

}
func TestClusterCommandAndNodeRoutesAreProtected(t *testing.T) {
	found := map[string]bool{}
	for _, spec := range ProtectedActionCatalog(&App{}) {
		if spec.Name == "clusternodes" || spec.Name == "clustercommand" || spec.Name == "disconnect" {
			if !spec.Protected {
				t.Fatal("cluster management route must be protected")
			}
			found[spec.Name] = true
		}
	}
	if len(found) != 3 {
		t.Fatalf("missing protected cluster routes: %+v", found)
	}
}

func TestExpectedRevisionRequiresExplicitNonnegativeInteger(t *testing.T) {
	for _, tc := range []struct {
		raw  string
		want int64
	}{{"", -1}, {"bad", -1}, {"-1", -1}, {"0", 0}, {"12", 12}} {
		c := &clusterSettingsContext{liveContext: liveContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: map[string]string{"expected_revision": tc.raw}}}}}
		if got := requestExpectedRevision(c); got != tc.want {
			t.Fatalf("revision %q got %d want %d", tc.raw, got, tc.want)
		}
	}
}

func testClusterRowsSnapshotConcurrent(t *testing.T) {
	client := &file.Client{Id: 1, Node: "a", Flow: &file.Flow{}, Cnf: &file.Config{}}
	other := &file.Client{Id: 2, Node: "b", Flow: &file.Flow{}, Cnf: &file.Config{}}
	tunnel := &file.Tunnel{Id: 3, Node: "a", Client: client, Flow: &file.Flow{}}
	host := &file.Host{Id: 4, Node: "a", Client: client, Flow: &file.Flow{}}
	stopped := make(chan struct{})
	go func() {
		defer close(stopped)
		for i := 0; i < 1000; i++ {
			client.Lock()
			client.Nodes = []file.ClusterNodeStatus{{Node: "b", Online: i%2 == 0}}
			client.Unlock()
			tunnel.Lock()
			tunnel.RunStatus = i%2 == 0
			tunnel.AppliedRevision = int64(i)
			tunnel.ApplyError = "runtime error"
			if i%2 == 0 {
				tunnel.Client = other
			} else {
				tunnel.Client = client
			}
			tunnel.Unlock()
			host.Lock()
			host.AppliedRevision = int64(i)
			host.ApplyError = "runtime error"
			if i%2 == 0 {
				host.Client = other
			} else {
				host.Client = client
			}
			host.Unlock()
		}
	}()
	for i := 0; i < 1000; i++ {
		for _, row := range []any{clientRateRows([]*file.Client{client}), tunnelRateRows([]*file.Tunnel{tunnel}), hostRateRows([]*file.Host{host})} {
			if _, err := json.Marshal(row); err != nil {
				t.Fatal(err)
			}
		}
	}
	<-stopped
	snapshot := clientRateRows([]*file.Client{client})[0]
	client.Lock()
	client.Nodes = nil
	client.Unlock()
	if len(snapshot.Nodes) == 0 {
		t.Fatal("client response retained live metadata")
	}
}
