package file

import (
	"bytes"
	"encoding/json"
	"errors"
	"net/http/httptest"
	"testing"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/crypt"
)

type testClusterBackend struct {
	ClusterBackend
	snapshot cluster.Snapshot
	failure  error
	calls    int
	changes  []cluster.Change
}

func (b *testClusterBackend) Snapshot() (cluster.Snapshot, error) { return b.snapshot, b.failure }
func (b *testClusterBackend) ApplyBatch(changes []cluster.Change) ([]cluster.Record, error) {
	b.calls++
	b.changes = changes
	if b.failure != nil {
		return nil, b.failure
	}
	records := []cluster.Record{}
	for _, c := range changes {
		records = append(records, cluster.Record{Kind: c.Kind, ID: c.ID, Node: c.Node, Version: c.Expected + 1, Data: c.Data, Deleted: c.Delete})
	}
	return records, nil
}
func clusterTestState(t *testing.T) (*JsonDb, *testClusterBackend) {
	t.Helper()
	db := NewJsonDb(t.TempDir())
	b := new(testClusterBackend)
	db.clusterState = &clusterPersistence{backend: b, node: "a", records: map[string]cluster.Record{}}
	return db, b
}

func TestClusterCanonicalNestedJSON(t *testing.T) {
	a := canonicalRecord(cluster.Record{Data: json.RawMessage(`{"Flow":{"TimeLimit":"x","FlowLimit":9007199254740993},"Id":1}`)})
	b := canonicalRecord(cluster.Record{Data: json.RawMessage(`{ "Id": 1, "Flow": {"FlowLimit":9007199254740993, "TimeLimit":"x"} }`)})
	if !bytes.Equal(a.Data, b.Data) {
		t.Fatal("equivalent nested JSON causes a spurious configuration write")
	}
	if !bytes.Contains(a.Data, []byte("9007199254740993")) {
		t.Fatal("integer precision lost")
	}
}

func TestClusterRejectsUnallocatedClient(t *testing.T) {
	db, b := clusterTestState(t)
	if err := db.ClusterSave("clients", &Client{Id: 0}); err == nil {
		t.Fatal("allocation failure was silently accepted")
	}
	if b.calls != 0 {
		t.Fatal("invalid client reached backend")
	}
}

func TestClusterVirtualLocalClientStaysEditable(t *testing.T) {
	db, b := clusterTestState(t)
	db.Clients.Store(-1, &Client{Id: -1, NoStore: true, Remark: "old"})
	if err := db.ClusterSave("clients", &Client{Id: -1, NoStore: true, Remark: "new"}); err != nil {
		t.Fatal(err)
	}
	c, _ := db.GetClient(-1)
	if c.Remark != "new" {
		t.Fatal("local-only client edit was discarded")
	}
	if b.calls != 0 {
		t.Fatal("virtual local client persisted to shared tables")
	}
}

func TestClusterFailedWritePreservesLiveClient(t *testing.T) {
	db, b := clusterTestState(t)
	live := &Client{Id: 1, Remark: "old", Flow: &Flow{InletFlow: 7}}
	db.Clients.Store(1, live)
	b.failure = errors.New("offline")
	if err := db.ClusterSave("clients", &Client{Id: 1, Remark: "new"}); err == nil {
		t.Fatal("database failure not returned")
	}
	got, _ := db.GetClient(1)
	if got != live || got.Remark != "old" || got.Flow.Values().InletFlow != 7 {
		t.Fatal("failed commit changed live state")
	}
}

func TestClusterCommittedClientKeepsRuntimeAndRebindsResources(t *testing.T) {
	db, _ := clusterTestState(t)
	live := &Client{Id: 1, Remark: "old", Flow: &Flow{InletFlow: 7}, IsConnect: true}
	db.Clients.Store(1, live)
	task := &Tunnel{Id: 2, Client: live}
	db.Tasks.Store(2, task)
	if err := db.ClusterSave("clients", &Client{Id: 1, Remark: "new", Flow: &Flow{FlowLimit: 20}}); err != nil {
		t.Fatal(err)
	}
	got, _ := db.GetClient(1)
	if got.Remark != "new" || got.Flow != live.Flow || got.Flow.Values().InletFlow != 7 || got.Flow.Values().FlowLimit != 20 || !got.IsConnect || task.Client != got {
		t.Fatal("commit lost live runtime or left stale client references")
	}
}

func TestClusterUnchangedFlushDoesNotWriteOrDisconnect(t *testing.T) {
	db, b := clusterTestState(t)
	c := &Client{Id: 1, Revision: 3, Flow: &Flow{FlowLimit: 10, InletFlow: 99}, Cnf: &Config{Compress: true}}
	db.Clients.Store(1, c)
	data, err := ClusterConfig("clients", c)
	if err != nil {
		t.Fatal(err)
	}
	// MySQL normalizes JSON whitespace recursively.
	var pretty bytes.Buffer
	_ = json.Indent(&pretty, data, "", " ")
	db.clusterState.records["clients:1"] = canonicalRecord(cluster.Record{Kind: "clients", ID: 1, Node: "a", Version: 3, Data: pretty.Bytes()})
	db.clusterState.hooks.Before = func(string, int) { t.Fatal("unchanged config disconnected client") }
	if err := db.ClusterFlush("clients"); err != nil {
		t.Fatal(err)
	}
	if b.calls != 0 {
		t.Fatal("unchanged runtime produced configuration write")
	}
}

func TestClusterOfflineClientStillPublishesDisconnect(t *testing.T) {
	db, _ := clusterTestState(t)
	db.Clients.Store(1, &Client{Id: 1, Node: "b", IsConnect: false, Flow: &Flow{}})
	rows := ClusterRuntimeRows(db)
	for _, r := range rows {
		if r.Kind == "clients" && r.ID == 1 {
			return
		}
	}
	t.Fatal("a previously connected client cannot publish its disconnected state on another node")
}

func TestClusterSecretPasswordCommittedBeforeRuntimeIndex(t *testing.T) {
	db, b := clusterTestState(t)
	db.Clients.Store(1, &Client{Id: 1})
	task := &Tunnel{Id: 2, Mode: "secret", Client: &Client{Id: 1}}
	if err := (&DbUtils{JsonDb: db}).NewTask(task); err != nil {
		t.Fatal(err)
	}
	var saved Tunnel
	if len(b.changes) != 1 || json.Unmarshal(b.changes[0].Data, &saved) != nil || saved.Password == "" {
		t.Fatal("generated runtime password is missing from committed config")
	}
	got, _ := (&DbUtils{JsonDb: db}).GetTask(2)
	if got.Password != saved.Password {
		t.Fatal("runtime password differs from shared config")
	}
}

func TestClusterDeletionUsesOneTransactionAndRemovesDependents(t *testing.T) {
	db, b := clusterTestState(t)
	c := &Client{Id: 1, Flow: &Flow{}}
	db.Clients.Store(1, c)
	task := &Tunnel{Id: 2, Client: c, Node: "b"}
	db.Tasks.Store(2, task)
	for _, v := range []struct {
		k   string
		id  int
		obj any
	}{{"clients", 1, c}, {"tasks", 2, task}} {
		data, _ := ClusterConfig(v.k, v.obj)
		db.clusterState.records[clusterKey(v.k, v.id)] = cluster.Record{Kind: v.k, ID: v.id, Node: "b", Version: 4, Data: data}
	}
	if err := db.ClusterDelete("clients", 1); err != nil {
		t.Fatal(err)
	}
	if b.calls != 1 || len(b.changes) != 2 {
		t.Fatal("client deletion is not atomic with dependent resources")
	}
	if _, ok := db.Tasks.Load(2); ok {
		t.Fatal("deleted client's task survives")
	}
	if _, ok := db.Clients.Load(1); ok {
		t.Fatal("deleted client survives")
	}
}

func TestClusterInvalidRecordDoesNotAdvanceAppliedState(t *testing.T) {
	db, _ := clusterTestState(t)
	err := db.clusterState.apply(db, []cluster.Record{{Kind: "tasks", ID: 2, Node: "a", Version: 1, Data: json.RawMessage(`{"Id":2,"Client":{"Id":999}}`)}})
	if err == nil {
		t.Fatal("missing client silently marked applied")
	}
	if _, ok := db.clusterState.records["tasks:2"]; ok {
		t.Fatal("invalid resource marked synchronized")
	}
}

func TestClusterSyncDeletionAndFailurePreserveConfirmedState(t *testing.T) {

	db, b := clusterTestState(t)

	data, _ := ClusterConfig("clients", &Client{Id: 10, Remark: "shared", Flow: &Flow{}})
	b.snapshot = cluster.Snapshot{Revision: 1, Records: []cluster.Record{{Kind: "clients", ID: 10, Node: "b", Version: 1, Data: data}}}
	if err := db.ClusterSync(); err != nil {
		t.Fatal(err)
	}
	c, err := db.GetClient(10)
	if err != nil {
		t.Fatal(err)
	}
	c.Flow.Add(7, 8)
	b.failure = errors.New("offline")
	if err := db.ClusterSync(); err == nil {
		t.Fatal("sync error hidden")
	}
	got, _ := db.GetClient(10)
	if got != c || got.Flow.Values().InletFlow != 7 {
		t.Fatal("database outage changed confirmed state")
	}
	b.failure = nil
	b.snapshot = cluster.Snapshot{Revision: 2}
	if err := db.ClusterSync(); err != nil {
		t.Fatal(err)
	}
	if _, ok := db.Clients.Load(10); ok {
		t.Fatal("remote deletion did not propagate")
	}
	if err := db.ClusterSync(); err != nil {
		t.Fatal(err)
	}
	if _, ok := db.Clients.Load(10); ok {
		t.Fatal("deleted record resurrected")
	}
}

func TestClusterForeignRoutesAreNotServedLocally(t *testing.T) {
	db, _ := clusterTestState(t)
	h := &Host{Id: 1, Node: "b", Host: "foreign.example", Scheme: "all"}
	db.Hosts.Store(1, h)
	db.hostIndex.Add(h.Host, h.Id)
	utils := &DbUtils{JsonDb: db}
	req := httptest.NewRequest("GET", "http://foreign.example/", nil)
	req.RequestURI = "/"
	if _, err := utils.MatchRequest(h.Host, req); err == nil {
		t.Fatal("foreign HTTP resource served on local node")
	}
	if _, err := utils.FindCertByHost(h.Host); err == nil {
		t.Fatal("foreign certificate selected on local node")
	}
	task := &Tunnel{Id: 2, Node: "b", Mode: "secret", Password: "remote-secret"}
	db.Tasks.Store(2, task)
	_ = db.taskPasswords.reserve(task, false)
	if got := utils.GetTaskBySecretIndex(crypt.SecretIndex(task.Password)); got != nil {
		t.Fatal("foreign indexed password resource served locally")
	}
	if got := utils.GetTaskByLegacySecret([]byte(crypt.Md5(task.Password))); got != nil {
		t.Fatal("foreign password resource served locally")
	}
}
