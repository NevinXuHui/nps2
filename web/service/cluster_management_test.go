package service

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"testing"
	"time"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/crypt"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
)

type managementClusterStore struct {
	file.ClusterBackend
	records  []cluster.Record
	reject   bool
	changes  []cluster.Change
	next     int
	commands []cluster.Command
}

func (s *managementClusterStore) Snapshot() (cluster.Snapshot, error) {
	return cluster.Snapshot{Records: s.records}, nil
}
func (s *managementClusterStore) ApplyBatch(changes []cluster.Change) ([]cluster.Record, error) {
	if s.reject {
		return nil, cluster.ErrConflict
	}
	s.changes = append(s.changes, changes...)
	out := []cluster.Record{}
	for _, c := range changes {
		r := cluster.Record{Kind: c.Kind, ID: c.ID, Node: c.Node, Version: c.Expected + 1, Deleted: c.Delete, Data: c.Data}
		out = append(out, r)
	}
	return out, nil
}
func (s *managementClusterStore) AllocateID(string) (int, error) { s.next++; return s.next, nil }
func (s *managementClusterStore) Nodes() ([]cluster.Node, error) {
	return []cluster.Node{{ID: "a", Name: "a", Seen: time.Now()}, {ID: "b", Name: "b", Seen: time.Now()}}, nil
}
func (s *managementClusterStore) Enqueue(node, action, kind string, id int, payload json.RawMessage) (int64, error) {
	n := int64(len(s.commands) + 1)
	s.commands = append(s.commands, cluster.Command{ID: n, Node: node, Action: action, Kind: kind, ObjectID: id, State: "queued"})
	return n, nil
}
func clusterManagementFixture(t *testing.T) (*managementClusterStore, *file.DbUtils) {
	t.Helper()
	s := &managementClusterStore{next: 200}
	db := file.New(t.TempDir())
	if e := db.JsonDb.ConfigureCluster(s, "a"); e != nil {
		t.Fatal(e)
	}
	data := []struct {
		kind  string
		id    int
		value string
	}{
		{"clients", 1, `{"Id":1,"VerifyKey":"old-key","Status":true,"Cnf":{},"Flow":{"InletFlow":12},"RateLimit":2}`},
		{"tasks", 2, `{"Id":2,"Client":{"Id":1},"Mode":"tcp","Port":18080,"Status":true,"Flow":{},"Target":{}}`},
		{"hosts", 3, `{"Id":3,"Client":{"Id":1},"Host":"old.example","Scheme":"all","Flow":{},"Target":{}}`},
		{"global", 0, `{"RateLimit":1,"MaxConn":5}`},
	}
	for _, d := range data {
		s.records = append(s.records, cluster.Record{Kind: d.kind, ID: d.id, Node: "b", Version: 10, Data: json.RawMessage(d.value)})
	}
	if e := db.JsonDb.ClusterSync(); e != nil {
		t.Fatal(e)
	}
	return s, db
}

// Cluster configuration is bootstrap-only, so run these integration cases in an isolated process.
func TestClusterManagementIntegration(t *testing.T) {
	if os.Getenv("NPS_WEB_CLUSTER_TEST") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestClusterManagementIntegration$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_WEB_CLUSTER_TEST=1")
		output, e := cmd.CombinedOutput()
		if e != nil {
			t.Fatalf("cluster integration: %v\n%s", e, output)
		}
		t.Log(string(output))
		return
	}

	t.Run("NPC host refresh preserves manual status and deletion", func(t *testing.T) {
		backend, db := clusterManagementFixture(t)

		c, _ := db.GetClient(1)
		svc := DefaultIndexService{Backend: Backend{Store: db, Repository: storeRepository{db: db}, Runtime: stubRuntime{}}}
		for _, action := range []string{"stop", "delete"} {
			for i := 0; i < 30; i++ {
				host := &file.Host{Id: 981, Node: "a", NoStore: true, Client: c, Host: "npc.example", Flow: &file.Flow{}, Target: &file.Target{}}
				db.JsonDb.Hosts.Store(host.Id, host)
				done := make(chan error, 1)
				go func() {
					if action == "stop" {
						done <- svc.StopHost(host.Id, "")
					} else {
						done <- svc.DeleteHost(host.Id)
					}
				}()
				next, refreshErr := db.RefreshNPCHost(host, &file.Host{Target: &file.Target{TargetStr: "new:2"}})
				if err := <-done; err != nil {
					t.Fatal(err)
				}
				current, err := db.GetHostById(host.Id)
				if action == "delete" {
					if err == nil {
						t.Fatal("NPC refresh resurrected deleted host")
					}
				} else {
					if refreshErr != nil || err != nil || !current.IsClose {
						t.Fatalf("manual stop lost: refresh=%v lookup=%v", refreshErr, err)
					}
					if current != next || current.Flow != host.Flow {
						t.Fatal("refresh lost identity or live flow")
					}
					if err := svc.StartHost(host.Id, ""); err != nil {
						t.Fatal(err)
					}
					current.RLock()
					closed := current.IsClose
					current.RUnlock()
					if closed {
						t.Fatal("manual start did not reach live NoStore host")
					}
				}
			}
		}
		if len(backend.changes) != 0 {
			t.Fatal("NoStore status/deletion wrote shared DB")
		}
	})
	t.Run("rejected client edit has no runtime or index side effects", func(t *testing.T) {
		s, db := clusterManagementFixture(t)
		s.reject = true
		original, _ := db.GetClient(1)
		limit := original.Rate.Limit()
		svc := DefaultClientService{Backend: NewBackend(db, nil), ConfigProvider: func() *servercfg.Snapshot { return &servercfg.Snapshot{} }}
		e := svc.Edit(EditClientInput{ID: 1, ExpectedRevision: 10, IsAdmin: true, VKey: "new-key", Remark: "new", RateLimit: 77})
		if !errors.Is(e, cluster.ErrConflict) {
			t.Fatalf("wrong error %v", e)
		}
		got, _ := db.GetClient(1)
		if got.VerifyKey != "old-key" || got.Remark == "new" || got.Rate.Limit() != limit {
			t.Fatal("rejected edit leaked into live configuration")
		}
		if _, err := db.GetClientIdByBlake2bVkey(crypt.Blake2b("old-key")); err != nil {
			t.Fatal("rejected save removed key index")
		}
	})
	t.Run("repository getters isolate edits", func(t *testing.T) {
		_, db := clusterManagementFixture(t)
		repo := storeRepository{db: db}
		c, e := repo.GetClient(1)
		if e != nil {
			t.Fatal(e)
		}
		c.Cnf.U = "changed"
		h, e := repo.GetHost(3)
		if e != nil {
			t.Fatal(e)
		}
		h.Host = "changed"
		tunnel, e := repo.GetTunnel(2)
		if e != nil {
			t.Fatal(e)
		}
		tunnel.Target.TargetStr = "changed"
		liveC, _ := db.GetClient(1)
		liveH, _ := db.GetHostById(3)
		liveT, _ := db.GetTask(2)
		if liveC.Cnf.U == "changed" || liveH.Host == "changed" || liveT.Target.TargetStr == "changed" {
			t.Fatal("repository returned a mutable live object")
		}
	})
	t.Run("global update retains CAS metadata", func(t *testing.T) {
		s, db := clusterManagementFixture(t)
		if e := (DefaultGlobalService{Backend: NewBackend(db, nil)}).Save(SaveGlobalInput{ExpectedRevision: 10, MaxConn: 12}); e != nil {
			t.Fatal(e)
		}
		if len(s.changes) != 1 || s.changes[0].Expected != 10 || s.changes[0].Node != "b" {
			t.Fatalf("global metadata lost: %+v", s.changes)
		}
	})
	t.Run("cluster task save owns lifecycle once", func(t *testing.T) {
		_, db := clusterManagementFixture(t)
		starts := 0
		db.JsonDb.SetClusterHooks(file.ClusterHooks{After: func(kind string, id int, deleted bool) {
			if kind == "tasks" && !deleted {
				starts++
			}
		}})
		svc := DefaultIndexService{Backend: Backend{Store: db, Repository: storeRepository{db: db}, Runtime: rejectExtraStartRuntime{}}}
		if _, e := svc.AddTunnel(TunnelInput{ClientID: 1, Tunnel: &file.Tunnel{Port: 18081, Mode: "tcp"}}); e != nil {
			t.Fatal(e)
		}
		if starts != 1 {
			t.Fatalf("resource applied %d times", starts)
		}
		if _, e := svc.EditTunnel(TunnelInput{ID: 2, ExpectedRevision: 10, Tunnel: &file.Tunnel{Port: 18080, Mode: "tcp"}}); e != nil {
			t.Fatal(e)
		}
		if starts != 2 {
			t.Fatalf("resource reapplied %d times", starts)
		}
	})
	t.Run("host save commits one object and retains owner", func(t *testing.T) {
		s, db := clusterManagementFixture(t)
		s.reject = true
		svc := DefaultIndexService{Backend: Backend{Store: db, Repository: storeRepository{db: db}, Runtime: stubRuntime{}}}
		if _, e := svc.EditHost(HostInput{ID: 3, ExpectedRevision: 10, Host: &file.Host{Host: "new.example", Scheme: "all"}}); !errors.Is(e, cluster.ErrConflict) {
			t.Fatal(e)
		}
		h, _ := db.GetHostById(3)
		if h.Host != "old.example" {
			t.Fatal("failed host edit changed live host")
		}
		s.reject = false
		if _, e := svc.EditHost(HostInput{ID: 3, ExpectedRevision: 10, Host: &file.Host{Host: "new.example", Scheme: "all"}}); e != nil {
			t.Fatal(e)
		}
		if len(s.changes) != 1 || s.changes[0].Kind != "hosts" || s.changes[0].Node != "b" || s.changes[0].Expected != 10 {
			t.Fatalf("host record metadata: %+v", s.changes)
		}
	})
	t.Run("foreign node port validation and owner-directed command", func(t *testing.T) {
		backend, db := clusterManagementFixture(t)
		svc := DefaultIndexService{Backend: Backend{Store: db, Repository: storeRepository{db: db}, Runtime: stubRuntime{portAvailable: func(*file.Tunnel) bool { t.Fatal("foreign node checked a local port"); return false }}}}
		if _, err := svc.AddTunnel(TunnelInput{Node: "b", ClientID: 1, Tunnel: &file.Tunnel{Mode: "tcp", Port: 19090}}); err != nil {
			t.Fatal(err)
		}
		if len(backend.changes) != 1 || backend.changes[0].Node != "b" {
			t.Fatal("selected node was not persisted")
		}
		if _, err := svc.AddTunnel(TunnelInput{Node: "missing", ClientID: 1, Tunnel: &file.Tunnel{Mode: "tcp", Port: 19091}}); err == nil {
			t.Fatal("unknown node accepted")
		}
		if _, err := svc.AddTunnel(TunnelInput{Node: "b", ClientID: 1, Tunnel: &file.Tunnel{Mode: "tcp"}}); err == nil {
			t.Fatal("remote automatic port accepted")
		}
		client, _ := db.GetClient(1)
		client.IsConnect = true
		id, err := NewBackend(db, nil).QueueClientCommand(1, "", "disconnect_client")
		if err != nil || id != 1 || backend.commands[0].Node != "a" {
			t.Fatalf("local online routing: %+v %v", backend.commands, err)
		}
		client.IsConnect = false
		id, err = NewBackend(db, nil).QueueClientCommand(1, "", "update_client")
		if err != nil || id != 2 || backend.commands[1].Node != "b" {
			t.Fatalf("owner routing: %+v %v", backend.commands, err)
		}
		if err := svc.ClearTunnel(2, "flow"); err != nil {
			t.Fatal(err)
		}
		if backend.commands[2].Node != "b" || backend.commands[2].Action != "reset_flow" {
			t.Fatal("flow reset did not route to owner")
		}
	})

	t.Run("stale browser revisions cannot overwrite current drafts", func(t *testing.T) {
		backend, db := clusterManagementFixture(t)
		client := DefaultClientService{Backend: NewBackend(db, nil), ConfigProvider: func() *servercfg.Snapshot { return &servercfg.Snapshot{} }}
		if err := client.Edit(EditClientInput{ID: 1, ExpectedRevision: 9, VKey: "old-key", IsAdmin: true}); !errors.Is(err, cluster.ErrConflict) {
			t.Fatalf("stale client accepted: %v", err)
		}
		svc := DefaultIndexService{Backend: Backend{Store: db, Repository: storeRepository{db: db}, Runtime: stubRuntime{}}}
		if _, err := svc.EditTunnel(TunnelInput{ID: 2, ExpectedRevision: 9, Tunnel: &file.Tunnel{Port: 18080, Mode: "tcp"}}); !errors.Is(err, cluster.ErrConflict) {
			t.Fatalf("stale task accepted: %v", err)
		}
		if _, err := svc.EditHost(HostInput{ID: 3, ExpectedRevision: 9, Host: &file.Host{Host: "old.example"}}); !errors.Is(err, cluster.ErrConflict) {
			t.Fatalf("stale host accepted: %v", err)
		}
		if err := (DefaultGlobalService{Backend: NewBackend(db, nil)}).Save(SaveGlobalInput{ExpectedRevision: 9, MaxConn: 12}); !errors.Is(err, cluster.ErrConflict) {
			t.Fatalf("stale global accepted: %v", err)
		}
		for _, resource := range []struct {
			kind string
			id   int
		}{{"clients", 1}, {"tasks", 2}, {"hosts", 3}} {
			if _, err := NewBackend(db, nil).ControlClusterObject(resource.kind, resource.id, 9, "flow_limit", "clear"); !errors.Is(err, cluster.ErrConflict) {
				t.Fatalf("stale control accepted %s: %v", resource.kind, err)
			}
			if err := NewBackend(db, nil).DeleteClusterObject(resource.kind, resource.id, 9); !errors.Is(err, cluster.ErrConflict) {
				t.Fatalf("stale delete accepted %s: %v", resource.kind, err)
			}
		}
		if len(backend.changes) != 0 {
			t.Fatal("stale browser wrote config")
		}
	})

	t.Run("unprivileged client reset cannot commit or queue", func(t *testing.T) {
		backend, db := clusterManagementFixture(t)
		err := (DefaultClientService{Backend: NewBackend(db, nil)}).Edit(EditClientInput{ID: 1, ExpectedRevision: 10, ResetFlow: true, Remark: "must not save"})
		if !errors.Is(err, ErrForbidden) {
			t.Fatalf("unprivileged reset accepted: %v", err)
		}
		if len(backend.changes) != 0 || len(backend.commands) != 0 {
			t.Fatal("unauthorized reset changed config or queued command")
		}
		live, _ := db.GetClient(1)
		if live.Flow.Values().InletFlow != 12 {
			t.Fatal("unauthorized flow reset")
		}
	})
	t.Run("snapshot locks mutable resource settings", func(t *testing.T) {
		_, db := clusterManagementFixture(t)
		client, _ := db.GetClient(1)
		tunnel, _ := db.GetTask(2)
		host, _ := db.GetHostById(3)
		stop := make(chan struct{})
		go func() {
			defer close(stop)
			for i := 0; i < 1000; i++ {
				tunnel.Modify(func(t *file.Tunnel) { t.Remark = strconv.Itoa(i) })
				host.Modify(func(h *file.Host) { h.Remark = strconv.Itoa(i) })
			}
		}()
		for i := 0; i < 1000; i++ {
			if _, err := ClusterObjectSnapshot(client); err != nil {
				t.Fatal(err)
			}
			if _, err := ClusterObjectSnapshot(tunnel); err != nil {
				t.Fatal(err)
			}
			if _, err := ClusterObjectSnapshot(host); err != nil {
				t.Fatal(err)
			}
		}
		<-stop
	})

	t.Run("control commits caller revision and routes reset receipt", func(t *testing.T) {
		backend, db := clusterManagementFixture(t)
		if _, err := NewBackend(db, nil).ControlClusterObject("tasks", 2, 10, "", "stop"); err != nil {
			t.Fatal(err)
		}
		if len(backend.changes) != 1 || backend.changes[0].Expected != 10 || backend.changes[0].Node != "b" {
			t.Fatalf("lost browser CAS or owner: %+v", backend.changes)
		}
		tunnel, _ := db.GetTask(2)
		if tunnel.Status {
			t.Fatal("stop config not installed")
		}
		if result, err := NewBackend(db, nil).ControlClusterObject("hosts", 3, 10, "flow", "clear"); err != nil || len(result.CommandIDs) != 1 || result.CommandIDs[0] != 1 || backend.commands[0].Node != "b" {
			t.Fatalf("owner receipt missing: %+v %v %+v", result, err, backend.commands)
		}
		if err := NewBackend(db, nil).DeleteClusterObject("hosts", 3, 10); err != nil {
			t.Fatal(err)
		}
		if len(backend.changes) != 2 || !backend.changes[1].Delete || backend.changes[1].Expected != 10 {
			t.Fatalf("delete lost browser CAS: %+v", backend.changes)
		}
	})
}

type rejectExtraStartRuntime struct{ stubRuntime }

func (rejectExtraStartRuntime) AddTunnel(*file.Tunnel) error {
	return errors.New("duplicate lifecycle")
}
func (rejectExtraStartRuntime) StartTunnel(int) error { return errors.New("duplicate lifecycle") }
func (rejectExtraStartRuntime) StopTunnel(int) error  { return errors.New("duplicate lifecycle") }
