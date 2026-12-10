package server

import (
	"errors"
	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/servercfg"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/bridge"
	"github.com/djylb/nps/lib/file"
)

type offlineBlockedBackend struct {
	*reviewCommandBackend
	entered, release chan struct{}
}

func (b *offlineBlockedBackend) Snapshot() (cluster.Snapshot, error) {
	if b.entered != nil {
		close(b.entered)
		<-b.release
		return cluster.Snapshot{}, errors.New("backend unavailable")
	}
	return b.reviewCommandBackend.Snapshot()
}

func offlinePort(t *testing.T) int {
	t.Helper()
	l, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	port := l.Addr().(*net.TCPAddr).Port
	l.Close()
	return port
}

func assertOfflinePort(t *testing.T, task *file.Tunnel, closed bool) {
	t.Helper()
	networks := []string{"tcp"}
	if task.Mode == "udp" {
		networks = []string{"udp"}
	}
	if task.Mode == "socks5" || task.Mode == "mixProxy" {
		networks = append(networks, "udp")
	}
	for _, network := range networks {
		addr := net.JoinHostPort("127.0.0.1", strconv.Itoa(task.Port))
		var err error
		if network == "udp" {
			var c net.PacketConn
			c, err = net.ListenPacket(network, addr)
			if err == nil {
				c.Close()
			}
		} else {
			var c net.Listener
			c, err = net.Listen(network, addr)
			if err == nil {
				c.Close()
			}
		}
		if (err == nil) != closed {
			t.Fatalf("%s listener closed=%v, bind error=%v", network, closed, err)
		}
	}
}

func TestOfflineIndependentListeners(t *testing.T) {
	if os.Getenv("NPS_OFFLINE_CHILD") == "" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestOfflineIndependentListeners$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_OFFLINE_CHILD=1")
		if out, err := cmd.CombinedOutput(); err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		return
	}
	backend := &offlineBlockedBackend{reviewCommandBackend: &reviewCommandBackend{}}
	if err := file.ConfigureCluster(backend, "a"); err != nil {
		t.Fatal(err)
	}
	db := file.GetDb()
	db.JsonDb.RunPath = t.TempDir()
	Bridge = bridge.NewTunnel(&RunList, 30)
	c := &file.Client{Id: 71, Status: true, IsConnect: true, Cnf: &file.Config{}, Flow: &file.Flow{}}
	db.JsonDb.Clients.Store(c.Id, c)
	for i, mode := range []string{"tcp", "udp", "mixProxy", "socks5", "httpProxy", "tcpTrans", "file"} {
		t.Run(mode, func(t *testing.T) {
			task := &file.Tunnel{Id: 701 + i, Node: "a", Revision: 9, Client: c, Mode: mode, Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Socks5Proxy: true, Flow: &file.Flow{}, Target: &file.Target{TargetStr: "127.0.0.1:9"}}
			if mode == "file" {
				task.Target.TargetStr = "file://offline-fixture"
			}
			db.JsonDb.Tasks.Store(task.Id, task)
			t.Cleanup(func() { closeClusterTask(task.Id); db.JsonDb.Tasks.Delete(task.Id); Bridge.Client.Delete(c.Id) })
			if err := AddTask(task); err != nil {
				t.Fatal(err)
			}
			assertOfflinePort(t, task, true)
			Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0)))
			reconcileOfflineListeners()
			assertOfflinePort(t, task, false)
			Bridge.Client.Delete(c.Id)
			reconcileOfflineListeners()
			assertOfflinePort(t, task, true)
			if !task.WaitingClient || task.RunStatus || task.ApplyError != "" || task.AppliedRevision != 9 {
				t.Fatal("wrong waiting runtime")
			}
			Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("reconnected", "test", 0)))
			for n := 0; n < 4; n++ {
				reconcileOfflineListeners()
			}
			assertOfflinePort(t, task, false)
			if task.WaitingClient || !task.RunStatus || task.ApplyError != "" {
				t.Fatal("reconnect did not clear waiting runtime")
			}
			task.Lock()
			task.Status = false
			task.Unlock()
			reconcileOfflineListeners()
			Bridge.Client.Delete(c.Id)
			reconcileOfflineListeners()
			Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("again", "test", 0)))
			reconcileOfflineListeners()
			assertOfflinePort(t, task, true)
			if task.WaitingClient {
				t.Fatal("disabled task is waiting")
			}
			task.Lock()
			task.Status = true
			task.Unlock()
			if !task.Status || task.Revision != 9 {
				t.Fatal("offline changed desired config")
			}
		})
	}
	setLocalProxy := func(t *testing.T, enabled bool) {
		t.Helper()
		path := filepath.Join(t.TempDir(), "nps.conf")
		if err := os.WriteFile(path, []byte("allow_local_proxy="+strconv.FormatBool(enabled)+"\n"), 0600); err != nil {
			t.Fatal(err)
		}
		if err := servercfg.Load(path); err != nil {
			t.Fatal(err)
		}
	}
	t.Run("disabled-global-local-proxy-requires-npc", func(t *testing.T) {
		setLocalProxy(t, false)
		Bridge.Client.Delete(c.Id)
		task := &file.Tunnel{Id: 800, Node: "a", Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{LocalProxy: true, TargetStr: "127.0.0.1:9"}}
		db.JsonDb.Tasks.Store(task.Id, task)
		defer func() { closeClusterTask(task.Id); db.JsonDb.Tasks.Delete(task.Id) }()
		if err := AddTask(task); err != nil {
			t.Fatal(err)
		}
		assertOfflinePort(t, task, true)
		if !task.WaitingClient {
			t.Fatal("local target bypassed disabled local-proxy feature")
		}
	})

	t.Run("local-and-owner-exceptions", func(t *testing.T) {
		setLocalProxy(t, true)
		defer setLocalProxy(t, false)
		Bridge.Client.Delete(c.Id)
		for i, mode := range []string{"tcp", "udp", "secret", "p2p"} {
			task := &file.Tunnel{Id: 801 + i, Node: "a", Client: c, Mode: mode, Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{LocalProxy: mode == "tcp" || mode == "udp"}}
			db.JsonDb.Tasks.Store(task.Id, task)
			if err := AddTask(task); err != nil {
				t.Fatal(err)
			}
			reconcileOfflineListeners()
			if _, ok := RunList.Load(task.Id); !ok {
				t.Fatal("local/special task stopped")
			}
			if mode != "secret" && mode != "p2p" {
				assertOfflinePort(t, task, false)
			}
			closeClusterTask(task.Id)
			db.JsonDb.Tasks.Delete(task.Id)
		}
		virtualFile := &file.Tunnel{Id: 810, Node: "a", Client: c, Mode: "file", Status: true, Port: 0, ServerIp: "127.0.0.1", Flow: &file.Flow{}, Target: &file.Target{TargetStr: "file://virtual-fixture"}}
		db.JsonDb.Tasks.Store(virtualFile.Id, virtualFile)
		if err := AddTask(virtualFile); err != nil {
			t.Fatal(err)
		}
		reconcileOfflineListeners()
		if _, ok := RunList.Load(virtualFile.Id); !ok {
			t.Fatal("port-zero file lifecycle changed")
		}
		closeClusterTask(virtualFile.Id)
		db.JsonDb.Tasks.Delete(virtualFile.Id)
		for i, id := range []int{-1, 0} {
			task := &file.Tunnel{Id: 811 + i, Node: "a", Client: &file.Client{Id: id, Cnf: &file.Config{}, Flow: &file.Flow{}}, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
			db.JsonDb.Tasks.Store(task.Id, task)
			if err := AddTask(task); err != nil {
				t.Fatal(err)
			}
			reconcileOfflineListeners()
			assertOfflinePort(t, task, false)
			closeClusterTask(task.Id)
			db.JsonDb.Tasks.Delete(task.Id)
		}
		foreign := &file.Tunnel{Id: 820, Node: "b", Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		db.JsonDb.Tasks.Store(foreign.Id, foreign)
		Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0)))
		if err := AddTask(foreign); err != nil {
			t.Fatal(err)
		}
		reconcileOfflineListeners()
		assertOfflinePort(t, foreign, true)
		if foreign.WaitingClient {
			t.Fatal("foreign runtime mutated")
		}
		db.JsonDb.Tasks.Delete(foreign.Id)
	})
	t.Run("database-stall-and-stale-deleted-task", func(t *testing.T) {
		task := &file.Tunnel{Id: 830, Node: "a", Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		db.JsonDb.Tasks.Store(task.Id, task)
		if err := AddTask(task); err != nil {
			t.Fatal(err)
		}
		entered, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
		go func() { file.ClusterWithLock(func() error { close(entered); <-release; return nil }); close(done) }()
		<-entered
		Bridge.Client.Delete(c.Id)
		reconciled := make(chan struct{})
		go func() { reconcileOfflineListeners(); close(reconciled) }()
		select {
		case <-reconciled:
		case <-time.After(time.Second):
			close(release)
			<-done
			t.Fatal("DB lifecycle lock blocks offline close")
		}
		assertOfflinePort(t, task, true)
		close(release)
		<-done
		db.JsonDb.Tasks.Delete(task.Id)
		Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("new", "test", 0)))
		applyClusterTask(task)
		assertOfflinePort(t, task, true)
		closeClusterTask(task.Id)
	})
	t.Run("concurrent-reconnect-and-start", func(t *testing.T) {
		task := &file.Tunnel{Id: 840, Node: "a", Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		db.JsonDb.Tasks.Store(task.Id, task)
		var wg sync.WaitGroup
		wg.Add(2)
		go func() {
			defer wg.Done()
			for i := 0; i < 30; i++ {
				Bridge.Client.Delete(c.Id)
				reconcileOfflineListeners()
				Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("new", "test", 0)))
				reconcileOfflineListeners()
			}
		}()
		go func() {
			defer wg.Done()
			for i := 0; i < 60; i++ {
				if err := AddTask(task); err != nil {
					t.Error(err)
				}
			}
		}()
		wg.Wait()
		reconcileOfflineListeners()
		assertOfflinePort(t, task, false)
		closeClusterTask(task.Id)
		db.JsonDb.Tasks.Delete(task.Id)
	})

	t.Run("bind-failure-is-not-waiting", func(t *testing.T) {
		Bridge.Client.Delete(c.Id)
		occupied, err := net.Listen("tcp", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		task := &file.Tunnel{Id: 850, Node: "a", Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: occupied.Addr().(*net.TCPAddr).Port, Flow: &file.Flow{}, Target: &file.Target{}}
		db.JsonDb.Tasks.Store(task.Id, task)
		defer func() { occupied.Close(); closeClusterTask(task.Id); db.JsonDb.Tasks.Delete(task.Id) }()
		if err := AddTask(task); err != nil {
			t.Fatal("offline task attempted to bind")
		}
		Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0)))
		if err := AddTask(task); err == nil {
			t.Fatal("occupied port accepted")
		}
		if task.WaitingClient || task.ApplyError == "" {
			t.Fatal("bind failure incorrectly represented as waiting")
		}
		occupied.Close()
		reconcileOfflineListeners()
		assertOfflinePort(t, task, false)
	})
	t.Run("nostore-waiting-manual-disable", func(t *testing.T) {
		Bridge.Client.Delete(c.Id)
		task := &file.Tunnel{Id: 855, Node: "a", NoStore: true, Client: c, Mode: "tcp", ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewTask(task); err != nil {
			t.Fatal(err)
		}
		if err := StartTask(task.Id); err != nil {
			t.Fatal(err)
		}
		if !task.WaitingClient {
			t.Fatal("NoStore offline startup not waiting")
		}
		if err := StopServer(task.Id); err != nil {
			t.Fatalf("disable waiting task: %v", err)
		}
		Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("new", "test", 0)))
		reconcileOfflineListeners()
		assertOfflinePort(t, task, true)
		if task.Status || task.WaitingClient {
			t.Fatal("disabled NoStore task revived")
		}
		if err := DelTask(task.Id); err != nil {
			t.Fatal(err)
		}
	})

	t.Run("nostore-delete-races-reconnect", func(t *testing.T) {
		for i := 0; i < 300; i++ {
			task := &file.Tunnel{Id: 880, Node: "a", NoStore: true, Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
			db.JsonDb.Tasks.Store(task.Id, task)
			start := make(chan struct{})
			var wg sync.WaitGroup
			wg.Add(2)
			go func() { defer wg.Done(); <-start; AddTask(task) }()
			go func() { defer wg.Done(); <-start; DelTask(task.Id) }()
			close(start)
			wg.Wait()
			_, running := RunList.Load(task.Id)
			closeClusterTask(task.Id)
			if running {
				t.Fatal("deleted NoStore task retained a listener after reconnect")
			}
		}
	})

	t.Run("committed-configuration-races", func(t *testing.T) {
		file.SetClusterHooks(clusterTaskHooks())
		defer file.SetClusterHooks(file.ClusterHooks{})
		task := &file.Tunnel{Id: 860, Node: "a", Client: c, Mode: "tcp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		if err := db.NewTask(task); err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := 0; i < 80; i++ {
				reconcileOfflineListeners()
			}
		}()
		for i := 0; i < 40; i++ {
			current, _ := db.GetTask(task.Id)
			next := current.Clone()
			next.Status = i%2 == 0
			if err := db.UpdateTask(next); err != nil {
				t.Fatal(err)
			}
			if err := AddTask(current); err != nil {
				t.Fatal(err)
			}
		}
		wg.Wait()
		current, _ := db.GetTask(task.Id)
		if current.Status {
			t.Fatal("last disabled configuration lost")
		}
		reconcileOfflineListeners()
		assertOfflinePort(t, current, true)
		next := current.Clone()
		next.Status = true
		if err := db.UpdateTask(next); err != nil {
			t.Fatal(err)
		}
		current, _ = db.GetTask(task.Id)
		assertOfflinePort(t, current, false)
		if current.ApplyError != "" {
			t.Fatal("duplicate bind during committed configuration")
		}
		if err := db.DelTask(task.Id); err != nil {
			t.Fatal(err)
		}
		applyClusterTask(current)
		reconcileOfflineListeners()
		assertOfflinePort(t, current, true)
	})
	t.Run("worker-continues-during-database-failure", func(t *testing.T) {
		task := &file.Tunnel{Id: 870, Node: "a", Client: c, Mode: "udp", Status: true, ServerIp: "127.0.0.1", Port: offlinePort(t), Flow: &file.Flow{}, Target: &file.Target{}}
		db.JsonDb.Tasks.Store(task.Id, task)
		if err := AddTask(task); err != nil {
			t.Fatal(err)
		}
		defer func() { closeClusterTask(task.Id); db.JsonDb.Tasks.Delete(task.Id) }()
		backend.entered = make(chan struct{})
		backend.release = make(chan struct{})
		done := make(chan error, 1)
		go func() { done <- file.ClusterSync() }()
		<-backend.entered
		defer func() {
			close(backend.release)
			if err := <-done; err == nil {
				t.Error("expected unavailable snapshot")
			}
		}()
		startOfflineListenerWorker()
		Bridge.Client.Delete(c.Id)
		waitFor := func(closed bool) {
			t.Helper()
			deadline := time.Now().Add(2500 * time.Millisecond)
			for time.Now().Before(deadline) {
				probe, err := net.ListenPacket("udp", net.JoinHostPort("127.0.0.1", strconv.Itoa(task.Port)))
				if err == nil {
					probe.Close()
				}
				if (err == nil) == closed {
					return
				}
				time.Sleep(10 * time.Millisecond)
			}
			t.Fatalf("worker did not reach closed=%v during blocked database request", closed)
		}
		waitFor(true)
		Bridge.Client.Store(c.Id, bridge.NewClient(c.Id, bridge.NewNode("online", "test", 0)))
		waitFor(false)
	})

}
