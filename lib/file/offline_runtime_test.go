package file

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/lib/cluster"
)

func TestWaitingClientRuntimeRoundTrip(t *testing.T) {
	GetDb()
	db, backend := clusterTestState(t)
	old := Db
	Db = &DbUtils{JsonDb: db}
	t.Cleanup(func() { Db = old })
	task := &Tunnel{}
	if err := json.Unmarshal([]byte(`{"Id":1,"Node":"a","Client":{"Id":1},"Status":true,"WaitingClient":true,"Revision":9}`), task); err != nil {
		t.Fatal(err)
	}
	db.Tasks.Store(1, task)
	var snapshot map[string]any
	b, _ := json.Marshal(task.Clone())
	json.Unmarshal(b, &snapshot)
	if snapshot["WaitingClient"] != true {
		t.Fatal("waiting state lost in API clone")
	}
	rows := ClusterRuntimeRows(db)
	var data map[string]any
	for _, row := range rows {
		if row.Kind == "tasks" {
			json.Unmarshal(row.Data, &data)
		}
	}
	if data["WaitingClient"] != true {
		t.Fatal("waiting state missing from runtime publication")
	}
	config, err := ClusterConfig("tasks", task)
	if err != nil {
		t.Fatal(err)
	}
	var fields map[string]any
	json.Unmarshal(config, &fields)
	if _, ok := fields["WaitingClient"]; ok {
		t.Fatal("waiting state persisted to shared config")
	}
	var objects sync.Map
	objects.Store(task.Id, task)
	path := filepath.Join(t.TempDir(), "tasks.json")
	if err := storeSyncMapToFile(&objects, path); err != nil {
		t.Fatal(err)
	}
	b, _ = os.ReadFile(path)
	var saved []map[string]any
	json.Unmarshal(b, &saved)
	if _, ok := saved[0]["WaitingClient"]; ok {
		t.Fatal("waiting state persisted to file config")
	}
	remote := &Tunnel{Id: 2, Node: "b"}
	db.Tasks.Store(2, remote)
	clusterState.backend = &reviewRuntimeBackend{testClusterBackend: backend, rows: []cluster.Runtime{{Kind: "tasks", ID: 2, Node: "b", Updated: time.Now(), Data: []byte(`{"WaitingClient":true,"AppliedRevision":9}`)}}}
	if err := ClusterRefreshRuntime(); err != nil {
		t.Fatal(err)
	}
	b, _ = json.Marshal(remote.Clone())
	json.Unmarshal(b, &snapshot)
	if snapshot["WaitingClient"] != true {
		t.Fatal("waiting state missing on remote management node")
	}
}
