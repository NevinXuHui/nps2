package file

import (
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/lib/cluster"
)

type reviewRuntimeBackend struct {
	*testClusterBackend
	rows []cluster.Runtime
}

func (b *reviewRuntimeBackend) Runtime() ([]cluster.Runtime, error) { return b.rows, nil }

func TestClusterRuntimeRefreshAndSnapshotsConcurrent(t *testing.T) {
	GetDb()
	db, backend := clusterTestState(t)
	old := Db
	Db = &DbUtils{JsonDb: db}
	t.Cleanup(func() { Db = old })
	c := &Client{Id: 1, Flow: &Flow{}}
	task := &Tunnel{Id: 1, Node: "b", Client: c, Flow: &Flow{}}
	host := &Host{Id: 1, Node: "b", Client: c, Flow: &Flow{}}
	local := &Tunnel{Id: 2, Node: "a", Client: c, Flow: &Flow{}}
	db.Clients.Store(1, c)
	db.Tasks.Store(1, task)
	db.Tasks.Store(2, local)
	db.Hosts.Store(1, host)
	clusterState.backend = &reviewRuntimeBackend{testClusterBackend: backend, rows: []cluster.Runtime{
		{Kind: "tasks", ID: 1, Node: "b", Updated: time.Now(), Data: []byte(`{"RunStatus":true,"AppliedRevision":4,"ApplyError":"remote"}`)},
		{Kind: "hosts", ID: 1, Node: "b", Updated: time.Now(), Data: []byte(`{"AppliedRevision":4,"ApplyError":"remote"}`)},
		{Kind: "clients", ID: 1, Node: "b", Updated: time.Now(), Data: []byte(`{"IsConnect":true}`)},
	}}
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			if err := ClusterRefreshRuntime(); err != nil {
				t.Error(err)
				return
			}
			local.Lock()
			local.AppliedRevision = int64(i)
			local.RunStatus = i%2 == 0
			local.ApplyError = "local"
			local.Unlock()
		}
	}()
	go func() {
		defer wg.Done()
		for i := 0; i < 100; i++ {
			_ = task.Clone()
			if _, err := ClusterCloneHost(host); err != nil {
				t.Error(err)
			}
			if _, err := ClusterCloneClient(c); err != nil {
				t.Error(err)
			}
			_ = ClusterRuntimeRows(db)
		}
	}()
	wg.Wait()
	if task.AppliedRevision != 4 || host.AppliedRevision != 4 || len(c.Nodes) != 1 {
		t.Fatal("runtime metadata was not applied")
	}
}

func TestClusterHostNormalizationAndOwnerDuplicateCheck(t *testing.T) {
	db, backend := clusterTestState(t)
	c := &Client{Id: 1}
	db.Clients.Store(1, c)
	utils := &DbUtils{JsonDb: db}
	first := &Host{Id: 1, Node: "b", Host: "tls.example", Client: c, CertFile: "-----BEGIN CERTIFICATE-----", KeyFile: "key"}
	if err := utils.NewHost(first); err != nil {
		t.Fatal(err)
	}
	h, _ := utils.GetHostById(1)
	if h.Location != "/" || h.Scheme != "all" || h.CertType != "text" || h.CertHash == "" {
		t.Fatalf("new cluster host missed initialization: location=%q scheme=%q cert=%q hash=%q", h.Location, h.Scheme, h.CertType, h.CertHash)
	}
	before := backend.calls
	if err := utils.NewHost(&Host{Id: 2, Node: "b", Host: "tls.example", Client: c}); err == nil {
		t.Error("duplicate route accepted on managed foreign owner")
	}
	if backend.calls != before {
		t.Error("duplicate reached backend")
	}
	if err := utils.NewHost(&Host{Id: 3, Node: "a", Host: "tls.example", Client: c}); err != nil {
		t.Fatalf("different owner cannot reuse ingress: %v", err)
	}
}

func TestClusterNPCAndCertificateQueriesIgnoreForeignOwners(t *testing.T) {
	GetDb()
	db, _ := clusterTestState(t)
	old := Db
	Db = &DbUtils{JsonDb: db}
	t.Cleanup(func() { Db = old })
	c := &Client{Id: 1}
	db.Tasks.Store(1, &Tunnel{Id: 1, Node: "b", Port: 12345, Client: c})
	db.Hosts.Store(2, &Host{Id: 2, Node: "b", Host: "same.example", Location: "/", Client: c, CertFile: "cert", KeyFile: "key"})
	if _, ok := c.HasTunnel(&Tunnel{Port: 12345}); ok {
		t.Error("foreign tunnel suppressed NPC local ingress")
	}
	if _, ok := c.HasHost(&Host{Host: "same.example", Location: "/"}); ok {
		t.Error("foreign host suppressed NPC local ingress")
	}
	seen := 0
	Db.RangeClientCertHosts(1, func(*Host) bool { seen++; return true })
	if seen != 0 {
		t.Error("foreign certificate included in local candidates")
	}
	db.Tasks.Store(3, &Tunnel{Id: 3, Node: "a", Port: 12345, Client: c})
	db.Hosts.Store(4, &Host{Id: 4, Node: "a", Host: "same.example", Location: "/", Client: c, CertFile: "cert", KeyFile: "key"})
	if got, ok := c.HasTunnel(&Tunnel{Port: 12345}); !ok || got.Id != 3 {
		t.Error("local tunnel not found")
	}
	if got, ok := c.HasHost(&Host{Host: "same.example", Location: "/"}); !ok || got.Id != 4 {
		t.Error("local host not found")
	}
	Db.RangeClientCertHosts(1, func(h *Host) bool {
		if h.Id != 4 {
			t.Error("foreign cert leaked")
		}
		return true
	})
}

func TestClusterNoStoreTaskSkipsPersistentFlush(t *testing.T) {
	db, backend := clusterTestState(t)
	c := &Client{Id: 1}
	db.Clients.Store(1, c)
	persistent := &Tunnel{Id: 1, Client: c, Node: "a", Remark: "saved"}
	data, _ := ClusterConfig("tasks", persistent)
	clusterState.records["tasks:1"] = canonicalRecord(cluster.Record{Kind: "tasks", ID: 1, Node: "a", Version: 1, Data: data})
	db.Tasks.Store(1, persistent)
	persistent.Remark = "unsaved legacy mutation"
	utils := &DbUtils{JsonDb: db}
	dynamic := &Tunnel{Id: 2, Client: c, NoStore: true}
	if err := utils.NewTask(dynamic); err != nil {
		t.Fatal(err)
	}
	if err := utils.UpdateTask(dynamic); err != nil {
		t.Fatal(err)
	}
	if err := utils.DelTask(dynamic.Id); err != nil {
		t.Fatal(err)
	}
	if backend.calls != 0 {
		t.Fatal("NoStore operation flushed unrelated persistent changes")
	}
}

func TestClusterDeleteExpectedRejectsStalePageVersion(t *testing.T) {
	db, backend := clusterTestState(t)
	c := &Client{Id: 1, Revision: 2}
	db.Clients.Store(1, c)
	clusterState.records["clients:1"] = cluster.Record{Kind: "clients", ID: 1, Node: "a", Version: 2}
	// Use the management contract dynamically so the initial red run can compile.
	type expectedDeleter interface {
		ClusterDeleteExpected(string, int, int64) error
	}
	deleter, ok := any(db).(expectedDeleter)
	if !ok {
		t.Fatal("version-bound delete API is missing")
	}
	if err := deleter.ClusterDeleteExpected("clients", 1, 1); !errors.Is(err, cluster.ErrConflict) {
		t.Fatalf("stale page delete: %v", err)
	}
	if backend.calls != 0 {
		t.Fatal("stale delete reached backend")
	}
	if _, ok := db.Clients.Load(1); !ok {
		t.Fatal("stale page deleted new object")
	}
	if err := deleter.ClusterDeleteExpected("clients", 1, 2); err != nil {
		t.Fatal(err)
	}
	if _, ok := db.Clients.Load(1); ok {
		t.Fatal("current version not deleted")
	}
}
