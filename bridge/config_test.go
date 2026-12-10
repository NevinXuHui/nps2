package bridge

import (
	"io"
	"net"
	"sync"
	"testing"
	"time"

	"github.com/djylb/nps/lib/common"
	"github.com/djylb/nps/lib/conn"
	"github.com/djylb/nps/lib/crypt"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/version"
)

func TestNewConfigIgnoresClientIdentity(t *testing.T) {
	_ = file.GetDb()
	useTestDb(t)
	existing := file.NewClient("existing-vkey", false, false)
	existing.Id = 7
	if err := file.GetDb().NewClient(existing); err != nil {
		t.Fatal(err)
	}

	b := NewTunnel(&sync.Map{}, 30)
	clientSide, serverSide := net.Pipe()
	defer func() { _ = clientSide.Close() }()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.getConfig(conn.NewConn(serverSide), true, nil, version.GetLatestIndex(), "", "node-1")
	}()

	c := conn.NewConn(clientSide)
	_ = c.SetDeadline(time.Now().Add(5 * time.Second))
	sent := file.NewClient(existing.VerifyKey, true, true)
	sent.Id = existing.Id
	if _, err := c.SendInfo(sent, common.FlagNewConf); err != nil {
		t.Fatal(err)
	}
	if !c.GetAddStatus() {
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
	stored, err := file.GetDb().GetClient(existing.Id)
	if err != nil {
		t.Fatal(err)
	}
	if stored != existing || stored.VerifyKey != "existing-vkey" || stored.NoStore {
		t.Fatalf("stored client %d changed: %+v", existing.Id, stored)
	}
	id, err := file.GetDb().GetClientIdByBlake2bVkey(crypt.Blake2b(string(buf)))
	if err != nil || id == existing.Id {
		t.Fatalf("new client id = %d, %v", id, err)
	}
}

func TestNPCConfigRefreshTakesOverDisconnectedResources(t *testing.T) {
	file.GetDb()
	useTestDb(t)
	db := file.GetDb()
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
	file.WithNPCRegistration(func() { snapshot = db.JsonDb.SnapshotDisconnectedResources(client.Id) })
	b := NewTunnel(&sync.Map{}, 30)
	clientSide, serverSide := net.Pipe()
	done := make(chan struct{})
	go func() {
		defer close(done)
		b.getConfig(conn.NewConn(serverSide), false, client, version.GetLatestIndex(), "test", "new-session")
	}()
	defer func() { clientSide.Close(); <-done }()
	c := conn.NewConn(clientSide)
	c.SetDeadline(time.Now().Add(3 * time.Second))
	draft := &file.Tunnel{Mode: "tcp", Ports: "21345", Target: &file.Target{TargetStr: "127.0.0.1:10"}}
	if _, err := c.SendInfo(draft, common.FlagNewTask); err != nil {
		t.Fatal(err)
	}
	if !c.GetAddStatus() {
		t.Fatal("task refresh rejected")
	}
	next := <-b.OpenTask
	if next == oldTask || next.Status || next.Revision != 6 {
		t.Fatal("NPC refresh did not replace identity and preserve disable")
	}
	if next.Flow != oldTask.Flow {
		t.Fatal("NPC task refresh detached live traffic counters")
	}
	if got, ok := client.HasTunnel(&file.Tunnel{Port: 21345}); !ok || got != next {
		t.Fatal("HasTunnel returned stale registration")
	}
	hostDraft := &file.Host{Host: oldHost.Host, Location: "/", Target: &file.Target{TargetStr: "127.0.0.1:10"}}
	if _, err := c.SendInfo(hostDraft, common.FlagNewHost); err != nil {
		t.Fatal(err)
	}
	if !c.GetAddStatus() {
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
