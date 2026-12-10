package file

import (
	"testing"
	"time"
)

func TestDisconnectCleanupSerializesNewRegistrations(t *testing.T) {
	db, backend := clusterTestState(t)
	utils := &DbUtils{JsonDb: db}
	c := &Client{Id: 931, NoStore: true, Cnf: &Config{}, Flow: &Flow{}}
	task := &Tunnel{Id: 932, Node: "a", NoStore: true, Client: c, Mode: "tcp", Status: true, Flow: &Flow{}, Target: &Target{}}
	host := &Host{Id: 933, Node: "a", NoStore: true, Client: c, Host: "old.example", Flow: &Flow{}, Target: &Target{}}
	db.Clients.Store(c.Id, c)
	db.Tasks.Store(task.Id, task)
	db.Hosts.Store(host.Id, host)
	var snapshot *DisconnectedResources
	WithNPCRegistration(func() { snapshot = db.SnapshotDisconnectedResources(c.Id) })
	checked, release, cleaned := make(chan struct{}), make(chan struct{}), make(chan struct{})
	go func() {
		db.CleanupDisconnectedResources(snapshot, func() bool { close(checked); <-release; return false }, func(int) {}, func(int) {})
		close(cleaned)
	}()
	<-checked
	nextClient := &Client{Id: c.Id, NoStore: true, VerifyKey: "new-fixture", Cnf: &Config{}, Flow: &Flow{}}
	nextTask := task.Clone()
	nextTask.Client = nextClient
	nextHost := &Host{Id: host.Id, Node: "a", NoStore: true, Client: nextClient, Host: "new.example", Flow: &Flow{}, Target: &Target{}}
	registered := make(chan error, 3)
	go func() { registered <- utils.NewTask(nextTask) }()
	go func() { registered <- utils.NewHost(nextHost) }()
	go func() { registered <- utils.NewClient(nextClient) }()
	select {
	case err := <-registered:
		close(release)
		<-cleaned
		t.Fatalf("registration crossed cleanup decision: %v", err)
	case <-time.After(30 * time.Millisecond):
	}
	close(release)
	<-cleaned
	for i := 0; i < 3; i++ {
		if err := <-registered; err != nil {
			t.Fatal(err)
		}
	}
	if got, _ := utils.GetTask(task.Id); got != nextTask {
		t.Fatal("new task lost after cleanup")
	}
	if got, _ := utils.GetHostById(host.Id); got != nextHost {
		t.Fatal("new host lost after cleanup")
	}
	if got, _ := utils.GetClient(c.Id); got != nextClient {
		t.Fatal("new client lost after cleanup")
	}
	if backend.calls != 0 {
		t.Fatal("NoStore cleanup/registration performed shared DB writes")
	}
	if nextClient.Rate != nil {
		nextClient.Rate.Stop()
	}
}

func TestNPCRefreshTakesOverOldResourceIdentity(t *testing.T) {
	GetDb()
	db, _ := clusterTestState(t)
	previousDb := Db
	Db = &DbUtils{JsonDb: db}
	t.Cleanup(func() { Db = previousDb })
	c := &Client{Id: 941, Cnf: &Config{}, Flow: &Flow{}}
	task := &Tunnel{Id: 942, Port: 12345, Node: "a", NoStore: true, Client: c, Mode: "tcp", Status: false, Revision: 7, Flow: &Flow{InletFlow: 11}, Target: &Target{TargetStr: "old:1"}}
	host := &Host{Id: 943, Node: "a", NoStore: true, Client: c, Host: "refresh.example", Location: "/", IsClose: true, Flow: &Flow{InletFlow: 12}, Target: &Target{TargetStr: "old:1"}}
	db.Clients.Store(c.Id, c)
	db.Tasks.Store(task.Id, task)
	db.Hosts.Store(host.Id, host)
	var snapshot *DisconnectedResources
	WithNPCRegistration(func() { snapshot = db.SnapshotDisconnectedResources(c.Id) })
	next, err := Db.RefreshNPCTask(task, &Tunnel{Mode: "tcp", ServerIp: "127.0.0.1", Target: &Target{TargetStr: "new:2"}})
	if err != nil {
		t.Fatal(err)
	}
	nextHost, err := Db.RefreshNPCHost(host, &Host{Target: &Target{TargetStr: "new:2"}})
	if err != nil {
		t.Fatal(err)
	}
	// A new config session need not have established master membership yet.
	db.CleanupDisconnectedResources(snapshot, func() bool { return false }, func(int) { t.Fatal("closed refreshed task") }, func(int) { t.Fatal("invalidated refreshed host") })
	if got, _ := Db.GetTask(task.Id); got != next {
		t.Fatal("old snapshot removed NPC task refresh")
	}
	if got, _ := Db.GetHostById(host.Id); got != nextHost {
		t.Fatal("old snapshot removed NPC host refresh")
	}
	if next.Status || next.Revision != 7 || !nextHost.IsClose {
		t.Fatal("refresh changed desired disabled state")
	}
	if nextHost.Client != c || nextHost.Flow != host.Flow {
		t.Fatal("host refresh detached live client/traffic")
	}
	if got, ok := c.HasTunnel(next); !ok || got != next {
		t.Fatal("HasTunnel retained old task identity")
	}
	if got, ok := c.HasHost(nextHost); !ok || got != nextHost {
		t.Fatal("HasHost retained old host identity")
	}
}

func TestDisconnectCleanupRemovesOnlyCapturedOwnedNoStoreResources(t *testing.T) {
	db, _ := clusterTestState(t)
	c := &Client{Id: 951, NoStore: true, Cnf: &Config{}, Flow: &Flow{}}
	db.Clients.Store(c.Id, c)
	old := &Tunnel{Id: 952, Node: "a", NoStore: true, Client: c}
	durable := &Tunnel{Id: 953, Node: "a", Client: c}
	foreign := &Tunnel{Id: 954, Node: "b", NoStore: true, Client: c}
	host := &Host{Id: 955, Node: "a", NoStore: true, Client: c, Host: "old.example"}
	db.Tasks.Store(old.Id, old)
	db.Tasks.Store(durable.Id, durable)
	db.Tasks.Store(foreign.Id, foreign)
	db.Hosts.Store(host.Id, host)
	var snapshot *DisconnectedResources
	WithNPCRegistration(func() { snapshot = db.SnapshotDisconnectedResources(c.Id) })
	tasks, hosts := 0, 0
	db.CleanupDisconnectedResources(snapshot, func() bool { return false }, func(id int) {
		if id != 952 {
			t.Fatal("wrong task closed")
		}
		tasks++
	}, func(id int) {
		if id != 955 {
			t.Fatal("wrong host closed")
		}
		hosts++
	})
	if tasks != 1 || hosts != 1 {
		t.Fatal("old resource callbacks not applied")
	}
	if _, ok := db.Tasks.Load(old.Id); ok {
		t.Fatal("old task survived")
	}
	if _, ok := db.Hosts.Load(host.Id); ok {
		t.Fatal("old host survived")
	}
	if _, ok := db.Clients.Load(c.Id); ok {
		t.Fatal("old NoStore client survived")
	}
	if _, ok := db.Tasks.Load(durable.Id); !ok {
		t.Fatal("durable task removed")
	}
	if _, ok := db.Tasks.Load(foreign.Id); !ok {
		t.Fatal("foreign task removed")
	}
}

func TestNPCConcurrentRefreshAcceptsOneGeneration(t *testing.T) {
	db, _ := clusterTestState(t)
	utils := &DbUtils{JsonDb: db}
	c := &Client{Id: 961, Cnf: &Config{}, Flow: &Flow{}}
	old := &Tunnel{Id: 962, NoStore: true, Node: "a", Client: c, Mode: "tcp", Flow: &Flow{}, Target: &Target{}}
	db.Tasks.Store(old.Id, old)
	results := make(chan error, 2)
	for i := 0; i < 2; i++ {
		go func() { _, err := utils.RefreshNPCTask(old, &Tunnel{Mode: "tcp", Target: &Target{}}); results <- err }()
	}
	accepted := 0
	for i := 0; i < 2; i++ {
		if <-results == nil {
			accepted++
		}
	}
	if accepted != 1 {
		t.Fatalf("accepted %d refreshes from one generation", accepted)
	}
	current, _ := utils.GetTask(old.Id)
	if current.Flow != old.Flow {
		t.Fatal("refresh detached live traffic")
	}
}
