package server

import (
	"errors"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/bridge"
	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
)

type reviewCommandBackend struct {
	file.ClusterBackend
	commands                                    []cluster.Command
	finishFailure, runtimeFailure, crashRuntime bool
	finished                                    []string
	applyStarted                                chan struct{}
}

func (*reviewCommandBackend) Snapshot() (cluster.Snapshot, error) { return cluster.Snapshot{}, nil }
func (b *reviewCommandBackend) ApplyBatch(changes []cluster.Change) ([]cluster.Record, error) {
	if b.applyStarted != nil {
		b.applyStarted <- struct{}{}
	}
	var out []cluster.Record
	for _, c := range changes {
		out = append(out, cluster.Record{Kind: c.Kind, ID: c.ID, Node: c.Node, Version: c.Expected + 1, Data: c.Data, Deleted: c.Delete})
	}
	return out, nil
}
func (b *reviewCommandBackend) ClaimCommands(int) ([]cluster.Command, error) { return b.commands, nil }
func (b *reviewCommandBackend) FinishCommand(_ int64, message string) error {
	b.finished = append(b.finished, message)
	if b.finishFailure {
		return errors.New("receipt unavailable")
	}
	return nil
}
func (*reviewCommandBackend) Heartbeat(string) error { return nil }
func (b *reviewCommandBackend) PutRuntimes([]cluster.Runtime) error {
	if b.crashRuntime {
		panic("simulated process exit after side effect")
	}
	if b.runtimeFailure {
		return errors.New("runtime unavailable")
	}
	return nil
}

type reviewBlockedService struct {
	entered, release chan struct{}
	once             sync.Once
}

func (*reviewBlockedService) Start() error { return nil }
func (s *reviewBlockedService) Close() error {
	s.once.Do(func() { close(s.entered); <-s.release })
	return nil
}

// Each child starts with the same one-time bootstrap invariants as a real node.
func TestClusterReviewRuntime(t *testing.T) {
	scenario := os.Getenv("NPS_CLUSTER_REVIEW_SCENARIO")
	if scenario == "" {
		for _, name := range []string{"nostore", "receipt", "runtime", "crash", "disable", "delete", "lists", "rebind"} {
			t.Run(name, func(t *testing.T) {
				cmd := exec.Command(os.Args[0], "-test.run=^TestClusterReviewRuntime$", "-test.v")
				cmd.Env = append(os.Environ(), "NPS_CLUSTER_REVIEW_SCENARIO="+name)
				if output, err := cmd.CombinedOutput(); err != nil {
					t.Fatalf("%v\n%s", err, output)
				}
			})
		}
		return
	}
	backend := &reviewCommandBackend{}
	db := file.New(t.TempDir())
	if err := db.JsonDb.ConfigureCluster(backend, "a"); err != nil {
		t.Fatal(err)
	}
	srv := New(db, Config{CoreEntry: stubEntry{}, DisconnectTimeout: 30})
	defer srv.Close()
	db.JsonDb.RunPath = t.TempDir()
	c := &file.Client{Id: 1, Flow: &file.Flow{}}
	db.JsonDb.Clients.Store(1, c)
	if scenario == "nostore" {

		srv.bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0), bridge.Primary))
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		port := listener.Addr().(*net.TCPAddr).Port
		_ = listener.Close()
		task := &file.Tunnel{Id: 101, Node: "a", NoStore: true, Client: c, Mode: "tcp", ServerIp: "127.0.0.1", Port: port, Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewTask(task); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { srv.closeClusterTask(task.Id) })
		if err := srv.StartTunnel(task.Id); err != nil {
			t.Fatal(err)
		}
		probe, err := net.Listen("tcp", listener.Addr().String())
		if err == nil {
			_ = probe.Close()
			t.Fatal("NoStore StartTask did not bind its port")
		}
		if err := srv.StopTunnel(task.Id); err != nil {
			t.Fatal(err)
		}
		probe, err = net.Listen("tcp", listener.Addr().String())
		if err != nil {
			t.Fatalf("NoStore StopServer left listener: %v", err)
		}
		_ = probe.Close()
		if err := srv.StartTunnel(task.Id); err != nil {
			t.Fatal(err)
		}
		if err := srv.DeleteTunnel(task.Id); err != nil {
			t.Fatal(err)
		}
		probe, err = net.Listen("tcp", listener.Addr().String())
		if err != nil {
			t.Fatalf("NoStore DelTask left listener: %v", err)
		}
		_ = probe.Close()
		if _, ok := srv.tasks.Load(task.Id); ok {
			t.Fatal("NoStore service survived deletion")
		}
		return
	}
	task := &file.Tunnel{Id: 1, Node: "a", Client: c, Mode: "secret", Status: true, Flow: &file.Flow{InletFlow: 100}}
	if err := db.NewTask(task); err != nil {
		t.Fatal(err)
	}
	task, _ = db.GetTask(1)
	task.Flow.Add(100, 0)
	if scenario == "rebind" {

		host := &file.Host{Id: 2, Node: "a", Client: c, Host: "rebind.example", Flow: &file.Flow{InletFlow: 7}, Target: &file.Target{}}
		db.JsonDb.Hosts.Store(host.Id, host)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				client, err := db.GetClient(1)
				if err != nil {
					t.Error(err)
					return
				}
				draft, err := file.ClusterCloneClient(client)
				if err != nil {
					t.Error(err)
					return
				}
				draft.Remark = "rebound"
				if err := db.JsonDb.ClusterSave("clients", draft); err != nil {
					t.Error(err)
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 300; i++ {
				srv.ListTunnels(0, 0, "secret", 1, "", "Client.VerifyKey", "asc")
				srv.ListHosts(0, 0, 1, "", "Client.IsConnect", "asc")
				srv.dealClientData()
				_ = file.ClusterRuntimeRows(db.JsonDb)
			}
		}()
		wg.Wait()
		latest, _ := db.GetClient(1)
		task.RLock()
		taskClient := task.Client
		task.RUnlock()
		host.RLock()
		hostClient := host.Client
		host.RUnlock()
		if taskClient != latest || hostClient != latest {
			t.Fatal("client merge left stale resource reference")
		}
		if task.Flow.Values().InletFlow != 100 {
			t.Fatal("client merge lost task traffic")
		}
		return
	}
	if scenario == "lists" {

		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				srv.applyClusterTask(task)
				_ = srv.publishClusterRuntime()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 100; i++ {
				srv.ListTunnels(0, 0, "secret", 1, "", "RunStatus", "asc")
			}
		}()
		wg.Wait()
		srv.closeClusterTask(task.Id)
		return
	}
	backend.commands = []cluster.Command{{ID: 11, Node: "a", Action: "reset_flow", Kind: "tasks", ObjectID: 1}}
	if scenario == "receipt" || scenario == "runtime" || scenario == "crash" {
		backend.finishFailure = scenario == "receipt"
		backend.runtimeFailure = scenario == "runtime"
		backend.crashRuntime = scenario == "crash"
		func() {
			defer func() {
				if value := recover(); value != nil && scenario != "crash" {
					t.Fatalf("unexpected panic: %v", value)
				}
			}()
			_ = srv.processClusterCommands()
		}()
		if task.Flow.Values().InletFlow != 0 {
			t.Fatal("first reset not applied")
		}
		task.Flow.Add(17, 0)
		backend.finishFailure, backend.runtimeFailure, backend.crashRuntime = false, false, false
		if err := srv.processClusterCommands(); err != nil {
			t.Fatal(err)
		}
		if task.Flow.Values().InletFlow != 17 {
			t.Fatal("redelivery cleared traffic accumulated after first reset")
		}
		if scenario != "receipt" && backend.finished[len(backend.finished)-1] == "" {
			t.Fatal("failed/uncertain execution was reported successful")
		}
		journal := filepath.Join(db.JsonDb.RunPath, "conf", "cluster-commands-a.jsonl")
		info, err := os.Stat(journal)
		if err != nil || info.Mode().Perm() != 0o600 {
			t.Fatalf("durable private command journal missing: %v", err)
		}
		return
	}
	db.JsonDb.SetClusterHooks(file.ClusterHooks{Before: func(kind string, id int) {
		if kind == "tasks" {
			srv.closeClusterTask(id)
		}
	}, After: func(kind string, id int, deleted bool) {
		if kind == "tasks" && !deleted {
			v, _ := db.GetTask(id)
			srv.applyClusterTask(v)
		}
	}})
	blocked := &reviewBlockedService{entered: make(chan struct{}), release: make(chan struct{})}
	srv.tasks.Store(task.Id, blocked)
	backend.commands[0].Action = "restart_task"
	commandDone := make(chan error, 1)
	go func() { commandDone <- srv.processClusterCommands() }()
	select {
	case <-blocked.entered:
	case <-time.After(time.Second):
		t.Fatal("restart did not reach close barrier")
	}
	backend.applyStarted = make(chan struct{}, 1)
	configDone := make(chan error, 1)
	go func() {
		if scenario == "delete" {
			configDone <- db.DelTask(task.Id)
		} else {
			draft := task.Clone()
			draft.Status = false
			configDone <- db.UpdateTask(draft)
		}
	}()
	select {
	case <-backend.applyStarted:
		t.Error("config commit crossed in-flight lifecycle command")
	case <-time.After(80 * time.Millisecond):
	}
	close(blocked.release)
	if err := <-commandDone; err != nil {
		t.Fatal(err)
	}
	if err := <-configDone; err != nil {
		t.Fatal(err)
	}
	if _, ok := srv.tasks.Load(task.Id); ok {
		srv.closeClusterTask(task.Id)
		t.Fatal("stale restart survived disable/delete")
	}
}
