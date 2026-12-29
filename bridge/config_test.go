package bridge

import (
	"io"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/model"

	"github.com/djylb/nps/bridge/legacy"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/crypt"
)

func TestNewConfigIgnoresClientIdentity(t *testing.T) {
	db := useTestDb(t)
	existing := model.NewClient("existing-vkey", false, false)
	existing.Id = 7
	if err := db.NewClient(existing); err != nil {
		t.Fatal(err)
	}

	b := NewTunnel(db, &sync.Map{}, Options{CoreEntry: stubEntry{}, DisconnectTime: 30})
	clientSide, serverSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.getConfig(conn.NewConn(serverSide), true, nil, legacy.CapsOf(legacy.LatestIndex, ""), "node-1")
	}()

	c := conn.NewConn(clientSide)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	sent := model.NewClient(existing.VerifyKey, true, true)
	sent.Id = existing.Id
	if err := legacy.WriteClient(c, sent); err != nil {
		t.Fatal(err)
	}
	if ok, _ := legacy.ReadStatus(c); !ok {
		t.Fatal("config was not accepted")
	}
	buf := make([]byte, 16)
	if _, err := io.ReadFull(c, buf); err != nil {
		t.Fatal(err)
	}
	_ = clientSide.Close()
	<-done

	if string(buf) == existing.VerifyKey {
		t.Fatal("server returned the submitted verify key")
	}
	stored, err := db.GetClient(existing.Id)
	if err != nil {
		t.Fatal(err)
	}
	if stored != existing || stored.VerifyKey != "existing-vkey" || stored.NoStore {
		t.Fatalf("stored client %d changed: %+v", existing.Id, stored)
	}
	id, err := db.GetClientIdByBlake2bVkey(crypt.Blake2b(string(buf)))
	if err != nil || id == existing.Id {
		t.Fatalf("new client id = %d, %v", id, err)
	}
}

// A port conflict fails that task only: npc reads one failure for it, goes on
// with its next task and keeps its connection, and the statuses stay aligned.
func TestConfigPortConflictFailsOnlyThatTask(t *testing.T) {
	db := useTestDb(t)
	client := model.NewClient("conflict-vkey", false, false)
	if err := db.NewClient(client); err != nil {
		t.Fatal(err)
	}
	taken, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = taken.Close() }()
	takenPort := taken.Addr().(*net.TCPAddr).Port
	free, err := net.Listen("tcp", "0.0.0.0:0")
	if err != nil {
		t.Fatal(err)
	}
	freePort := free.Addr().(*net.TCPAddr).Port
	_ = free.Close()

	b := NewTunnel(db, &sync.Map{}, Options{CoreEntry: stubEntry{}, DisconnectTime: 30})
	b.OpenTask = make(chan *model.Tunnel, 8)
	b.Client.Store(client.Id, NewClient(client.Id, NewNode("node", "", legacy.LatestIndex), Primary))
	clientSide, serverSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.getConfig(conn.NewConn(serverSide), false, client, legacy.CapsOf(legacy.LatestIndex, ""), "node")
	}()
	c := conn.NewConn(clientSide)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))

	send := func(port int, remark string) bool {
		task := &model.Tunnel{Mode: "tcp", Ports: strconv.Itoa(port), Remark: remark, Target: &model.Target{TargetStr: "127.0.0.1:80"}}
		if err := legacy.WriteTask(c, task); err != nil {
			t.Fatal(err)
		}
		ok, _ := legacy.ReadStatus(c)
		return ok
	}
	if send(takenPort, "conflict") {
		t.Fatal("task on a taken port was accepted")
	}
	if !send(freePort, "ok") {
		t.Fatal("next task failed after a conflict")
	}
	_ = clientSide.Close()
	<-done

	if _, ok := b.Client.Load(client.Id); !ok {
		t.Fatal("port conflict removed the client")
	}
	var remarks []string
	db.JsonDb.Tasks.Range(func(_, v any) bool {
		remarks = append(remarks, v.(*model.Tunnel).Remark)
		return true
	})
	if len(remarks) != 1 || remarks[0] != "ok" {
		t.Fatalf("stored tasks = %v", remarks)
	}
}

func TestJoinNodeReplacesClosedClient(t *testing.T) {
	db := useTestDb(t)
	b := NewTunnel(db, &sync.Map{}, Options{CoreEntry: stubEntry{}, DisconnectTime: 30})
	closed := NewClient(9, NewNode("old", "", 8), Primary)
	_ = closed.Close()
	b.Client.Store(9, closed)

	client, node := b.joinNode(9, "new", NewNode("new", "", 8), func(*Node) {})
	if client == closed {
		t.Fatal("node joined a closed client")
	}
	v, _ := b.Client.Load(9)
	if v != client {
		t.Fatal("the joined client is not registered")
	}
	if n, ok := client.GetNodeByUUID("new"); !ok || n != node {
		t.Fatal("the node is not reachable through its client")
	}
}

func TestNPCConfigRefreshTakesOverDisconnectedResources(t *testing.T) {
	db := useTestDb(t)
	client := &file.Client{Id: 71, Status: true, Cnf: &file.Config{}, Flow: &file.Flow{}}
	db.JsonDb.Clients.Store(client.Id, client)
	oldTask := &file.Tunnel{Id: 72, NoStore: true, Client: client, Mode: "tcp", Port: 21345, Status: false, Revision: 6, Flow: &file.Flow{InletFlow: 17}, Target: &file.Target{TargetStr: "127.0.0.1:9"}}
	if err := db.NewTask(oldTask); err != nil {
		t.Fatal(err)
	}
	oldHost := &file.Host{Id: 73, NoStore: true, Client: client, Host: "npc-refresh.example", Location: "/", IsClose: true, Flow: &file.Flow{InletFlow: 18}, Target: &file.Target{TargetStr: "127.0.0.1:9"}}
	if err := db.NewHost(oldHost); err != nil {
		t.Fatal(err)
	}
	var snapshot *file.DisconnectedResources
	db.JsonDb.WithNPCRegistration(func() { snapshot = db.JsonDb.SnapshotDisconnectedResources(client.Id) })
	b := NewTunnel(db, &sync.Map{}, Options{CoreEntry: stubEntry{}, DisconnectTime: 30})
	oldTask.Routes = b.newRoutes(client.Id)
	oldHost.Routes = b.newRoutes(client.Id)
	clientSide, serverSide := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.getConfig(conn.NewConn(serverSide), false, client, legacy.CapsOf(legacy.LatestIndex, ""), "new-session")
	}()
	defer func() { clientSide.Close(); <-done }()
	c := conn.NewConn(clientSide)
	c.SetDeadline(time.Now().Add(3 * time.Second))
	draft := &file.Tunnel{Mode: "tcp", Ports: "21345", Target: &file.Target{TargetStr: "127.0.0.1:10"}}
	if err := legacy.WriteTask(c, draft); err != nil {
		t.Fatal(err)
	}
	if ok, _ := legacy.ReadStatus(c); !ok {
		t.Fatal("task refresh rejected")
	}
	next := <-b.OpenTask
	if next == oldTask || next.Status || next.Revision != 6 {
		t.Fatal("NPC refresh did not replace identity and preserve disable")
	}
	if next.Flow != oldTask.Flow {
		t.Fatal("NPC task refresh detached live traffic counters")
	}
	if got, ok := db.ClientTunnel(client, &file.Tunnel{Port: 21345}); !ok || got != next {
		t.Fatal("HasTunnel returned stale registration")
	}
	hostDraft := &file.Host{Host: oldHost.Host, Location: "/", Target: &file.Target{TargetStr: "127.0.0.1:10"}}
	if err := legacy.WriteHost(c, hostDraft); err != nil {
		t.Fatal(err)
	}
	if ok, _ := legacy.ReadStatus(c); !ok {
		t.Fatal("host refresh rejected")
	}
	nextHost := <-b.OpenHost
	if nextHost == oldHost || !nextHost.IsClose || nextHost.Flow != oldHost.Flow || nextHost.Client != client {
		t.Fatal("NPC host refresh lost disabled state or live references")
	}
	db.JsonDb.CleanupDisconnectedResources(snapshot, func() bool { return false }, func(int) { t.Fatal("old disconnect closed refreshed task") }, func(int) { t.Fatal("old disconnect removed refreshed host") })
	if got, _ := db.GetTask(next.Id); got != next {
		t.Fatal("refreshed task removed before master connection")
	}
	if got, _ := db.GetHostById(nextHost.Id); got != nextHost {
		t.Fatal("refreshed host removed before master connection")
	}
}
