package server

import (
	"os"
	"os/exec"
	"testing"
	"time"

	"github.com/djylb/nps/bridge"
	"github.com/djylb/nps/lib/file"
)

func TestNPCConfigLifecycle(t *testing.T) {
	if os.Getenv("NPS_LIFECYCLE_CHILD") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestNPCConfigLifecycle$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_LIFECYCLE_CHILD=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	db := file.New(t.TempDir())
	if err := db.JsonDb.ConfigureCluster(&reviewCommandBackend{}, "a"); err != nil {
		t.Fatal(err)
	}
	srv := New(db, Config{CoreEntry: stubEntry{}, DisconnectTimeout: 30})
	defer srv.Close()
	db.JsonDb.RunPath = t.TempDir()

	srv.bridge.OpenTask = make(chan *file.Tunnel)
	c := &file.Client{Id: 901, Status: true, Cnf: &file.Config{}, Flow: &file.Flow{}}
	db.JsonDb.Clients.Store(c.Id, c)
	srv.bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0), bridge.Primary))
	srv.goWork("bridge test", srv.dealBridgeTask)
	sendOpen := func(task *file.Tunnel) { srv.bridge.OpenTask <- task; srv.bridge.OpenTask <- nil }
	t.Run("disabled-stays-disabled", func(t *testing.T) {
		task := &file.Tunnel{Id: 902, Node: "a", NoStore: true, Client: c, Mode: "tcp", Status: true, Revision: 3, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewTask(task); err != nil {
			t.Fatal(err)
		}
		defer func() { srv.closeClusterTask(task.Id); db.JsonDb.Tasks.Delete(task.Id) }()
		if err := srv.StopTunnel(task.Id); err != nil {
			t.Fatal(err)
		}
		sendOpen(task)
		if task.Status || task.Revision != 3 {
			t.Fatal("NPC refresh changed disabled desired state")
		}
		assertOfflinePort(t, task, true)
	})
	t.Run("enabled-refresh-replaces-runtime", func(t *testing.T) {
		task := &file.Tunnel{Id: 903, Node: "a", NoStore: true, Client: c, Mode: "tcp", Status: true, Revision: 4, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewTask(task); err != nil {
			t.Fatal(err)
		}
		defer func() { srv.closeClusterTask(task.Id); db.JsonDb.Tasks.Delete(task.Id) }()
		if err := srv.AddTunnel(task); err != nil {
			t.Fatal(err)
		}
		previous, _ := srv.tasks.Load(task.Id)
		sendOpen(task)
		current, ok := srv.tasks.Load(task.Id)
		if !ok || current == previous {
			t.Fatal("same-pointer NPC refresh did not rebuild runtime")
		}
		if !task.Status || task.Revision != 4 {
			t.Fatal("NPC refresh changed desired state")
		}
		assertOfflinePort(t, task, false)
		replacement := task.Clone()
		replacement.Status = false
		if err := db.UpdateTask(replacement); err != nil {
			t.Fatal(err)
		}
		srv.closeClusterTask(task.Id)
		sendOpen(task)
		if replacement.Status {
			t.Fatal("old OpenTask changed replacement status")
		}
		assertOfflinePort(t, replacement, true)
	})
	t.Run("old-disconnect-only-removes-old-objects", func(t *testing.T) {
		// Keep the event queued until the replacements are registered.
		oldBridge := srv.bridge
		isolated := bridge.NewTunnel(db, &srv.tasks, bridge.Options{CoreEntry: stubEntry{}, DisconnectTime: 30})
		oldClient := &file.Client{Id: 910, NoStore: true, Status: true, Cnf: &file.Config{}, Flow: &file.Flow{}}
		db.JsonDb.Clients.Store(oldClient.Id, oldClient)
		oldTask := &file.Tunnel{Id: 911, Node: "a", NoStore: true, Client: oldClient, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewTask(oldTask); err != nil {
			t.Fatal(err)
		}
		oldHost := &file.Host{Id: 912, Node: "a", NoStore: true, Client: oldClient, Host: "old.example", Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewHost(oldHost); err != nil {
			t.Fatal(err)
		}
		isolated.Client.Store(oldClient.Id, bridge.NewClient(oldClient.Id, bridge.NewNode("old", "test", 0), bridge.Primary))
		isolated.DelClient(oldClient.Id)
		newClient := &file.Client{Id: 910, NoStore: true, Status: true, Cnf: &file.Config{}, Flow: &file.Flow{}}
		db.JsonDb.Clients.Store(newClient.Id, newClient)
		newTask := oldTask.Clone()
		newTask.Client = newClient
		if err := db.NewTask(newTask); err != nil {
			t.Fatal(err)
		}
		newHost := &file.Host{Id: 912, Node: "a", NoStore: true, Client: newClient, Host: "new.example", Flow: &file.Flow{}, Target: &file.Target{}}
		db.JsonDb.Hosts.Store(newHost.Id, newHost)
		// Forward the queued event to the real consumer. No new membership is needed
		// to establish that resource identity belongs to a newer registration.
		oldBridge.CloseClient <- <-isolated.CloseClient
		deadline := time.Now().Add(time.Second)
		for len(oldBridge.CloseClient) > 0 && time.Now().Before(deadline) {
			time.Sleep(time.Millisecond)
		}
		oldBridge.OpenTask <- nil
		got, _ := db.GetTask(newTask.Id)
		if got != newTask {
			t.Fatal("old event deleted replacement task")
		}
		gotHost, _ := db.GetHostById(newHost.Id)
		if gotHost != newHost {
			t.Fatal("old event deleted replacement host")
		}
		gotClient, _ := db.GetClient(newClient.Id)
		if gotClient != newClient {
			t.Fatal("old event deleted replacement client")
		}
	})
}

func TestNPCRefreshCannotUndoManualDecision(t *testing.T) {
	if os.Getenv("NPS_REFRESH_DECISION_CHILD") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestNPCRefreshCannotUndoManualDecision$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_REFRESH_DECISION_CHILD=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	db := file.New(t.TempDir())
	if err := db.JsonDb.ConfigureCluster(&reviewCommandBackend{}, "a"); err != nil {
		t.Fatal(err)
	}
	srv := New(db, Config{CoreEntry: stubEntry{}, DisconnectTimeout: 30})
	defer srv.Close()
	c := &file.Client{Id: 971, Status: true, Cnf: &file.Config{}, Flow: &file.Flow{}}
	db.JsonDb.Clients.Store(c.Id, c)

	srv.bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0), bridge.Primary))
	for i, action := range []string{"disable", "delete"} {
		t.Run(action, func(t *testing.T) {
			old := &file.Tunnel{Id: 972 + i, Node: "a", NoStore: true, Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
			if err := db.NewTask(old); err != nil {
				t.Fatal(err)
			}
			defer srv.closeClusterTask(old.Id)
			config := &file.Tunnel{Mode: "tcp", ServerIp: "127.0.0.1", Target: &file.Target{TargetStr: "127.0.0.1:9"}}
			if action == "disable" {
				if err := srv.StopTunnel(old.Id); err != nil {
					t.Fatal(err)
				}
			} else {
				if err := srv.DeleteTunnel(old.Id); err != nil {
					t.Fatal(err)
				}
			}
			next, refreshErr := db.RefreshNPCTask(old, config)
			if action == "delete" {
				if refreshErr == nil {
					t.Fatal("deleted identity accepted")
				}
				return
			}
			if refreshErr != nil {
				t.Fatal(refreshErr)
			}
			srv.restartNPCTask(next)
			current, err := db.GetTask(old.Id)
			if action == "delete" && err == nil {
				t.Fatal("stale NPC clone reinserted manually deleted task")
			}
			if action == "disable" && err == nil && current.Status {
				t.Fatal("stale NPC clone overwrote manual disable and reopened listener")
			}
		})
	}
}
