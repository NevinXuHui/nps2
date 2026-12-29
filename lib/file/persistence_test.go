package file

import (
	"errors"
	"os"
	"path/filepath"
	"testing"
)

type testPersistence struct {
	data map[string][]byte
	err  error
}

func (p *testPersistence) Load(k string) ([]byte, error) { return p.data[k], p.err }
func (p *testPersistence) Save(k string, b []byte) error {
	if p.err != nil {
		return p.err
	}
	p.data[k] = append([]byte(nil), b...)
	return nil
}

func TestPersistenceRestoresRelationships(t *testing.T) {
	p := &testPersistence{data: map[string][]byte{
		"clients": []byte(`[{"Id":7,"VerifyKey":"test-key","Flow":{"InletFlow":100}}]`),
		"tasks":   []byte(`[{"Id":9,"Mode":"tcp","Client":{"Id":7},"Target":{"TargetStr":"127.0.0.1:80"}}]`),
		"hosts":   []byte(`[{"Id":11,"Host":"example.test","Client":{"Id":7}}]`),
		"global":  []byte(`{}`)}}

	root := t.TempDir()
	db := NewJsonDb(root)
	db.SetPersistence(p)
	db.LoadClientFromJsonFile()
	db.LoadTaskFromJsonFile()
	db.LoadHostFromJsonFile()
	db.LoadGlobalFromJsonFile()
	c, ok := db.Clients.Load(7)
	if !ok {
		t.Fatal("client missing")
	}
	client := c.(*Client)
	defer client.Rate.Stop()
	task, ok := db.Tasks.Load(9)
	if !ok || task.(*Tunnel).Client != client {
		t.Fatal("task not linked to restored client")
	}
	host, ok := db.Hosts.Load(11)
	if !ok || host.(*Host).Client != client {
		t.Fatal("host not linked to restored client")
	}
	if client.Flow.InletFlow != 100 || db.ClientIncreaseId != 7 || db.TaskIncreaseId != 9 || db.HostIncreaseId != 11 {
		t.Fatal("persistent fields or sequences lost")
	}
	db.Clients.Store(8, &Client{Id: 8, NoStore: true})
	if err := db.StoreClientsToJsonFile(); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(root, "conf", "clients.json")); !os.IsNotExist(err) {
		t.Fatal("database mode touched JSON files")
	}
	next := NewJsonDb(root)
	next.SetPersistence(p)
	next.LoadClientFromJsonFile()
	next.Clients.Range(func(_, v any) bool { v.(*Client).Rate.Stop(); return true })
	if _, ok := next.Clients.Load(8); ok {
		t.Fatal("ephemeral client was persisted")
	}
	p.err = errors.New("database unavailable")
	utils := &DbUtils{JsonDb: db}
	if err := utils.DelTask(9); err == nil {
		t.Fatal("database save failure reported success")
	}
}

func TestReadImportRejectsMalformedSource(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "conf")
	os.MkdirAll(dir, 0700)
	source := []byte(`[{"Id":1},broken]`)
	path := filepath.Join(dir, "clients.json")
	os.WriteFile(path, source, 0600)
	if _, err := ReadImport(root); err == nil {
		t.Fatal("malformed import accepted")
	}
	b, _ := os.ReadFile(path)
	if string(b) != string(source) {
		t.Fatal("import modified source")
	}
}
