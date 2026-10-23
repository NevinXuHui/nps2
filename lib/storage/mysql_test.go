package storage_test

import (
	"context"
	"encoding/json"
	"os"
	"testing"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/storage"
)

// This test requires an explicitly provided disposable database; it never uses
// the application's configured database.
func TestMySQLPersistence(t *testing.T) {
	dsn := os.Getenv("NPS_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("set NPS_TEST_MYSQL_DSN to a disposable empty database")
	}
	db, err := storage.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.DB.Close()
	var count int
	if err = db.DB.QueryRow("SELECT COUNT(*) FROM nps_objects").Scan(&count); err != nil {
		t.Fatal(err)
	}
	if count != 0 {
		t.Fatal("integration database must be empty")
	}
	data := map[string][]byte{"clients": []byte(`[{"Id":1,"Remark":"客户端"}]`), "tasks": []byte(`[{"Id":2,"Mode":"tcp"}]`), "hosts": []byte(`[{"Id":3,"Host":"example.test"}]`), "global": []byte(`{"RateLimit":100}`)}
	broken := map[string][]byte{}
	for k, v := range data {
		broken[k] = v
	}
	broken["hosts"] = []byte(`[{"Id":3},{"Id":3}]`)
	if db.Import(broken) == nil {
		t.Fatal("duplicate ID import succeeded")
	}
	if err = db.DB.QueryRow("SELECT COUNT(*) FROM nps_objects").Scan(&count); err != nil || count != 0 {
		t.Fatalf("failed import was not atomic: count=%d err=%v", count, err)
	}
	if err = db.Import(data); err != nil {
		t.Fatal(err)
	}
	if db.Import(data) == nil {
		t.Fatal("repeated import succeeded")
	}
	if db.Save("clients", []byte(`[{"Id":1},{"Id":1}]`)) == nil {
		t.Fatal("invalid replacement succeeded")
	}
	reopened, err := storage.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer reopened.DB.Close()
	for kind, want := range data {
		got, err := reopened.Load(kind)
		if err != nil {
			t.Fatal(err)
		}
		var a, b any
		if json.Unmarshal(got, &a) != nil || json.Unmarshal(want, &b) != nil {
			t.Fatal("invalid JSON")
		}
		x, _ := json.Marshal(a)
		y, _ := json.Marshal(b)
		if string(x) != string(y) {
			t.Fatalf("%s round trip: %s != %s", kind, x, y)
		}
	}
	store, err := accesslog.Open(t.TempDir(), db.DB, 30)
	if err != nil {
		t.Fatal(err)
	}
	accesslog.SetDefault(store)
	defer func() { accesslog.SetDefault(nil); store.Close() }()
	a := accesslog.Start(accesslog.Record{Kind: "http", Source: "127.0.0.1:1234", Path: "/你好", Method: "GET"})
	a.Update(func(r *accesslog.Record) { r.ClientID = 4; r.HostID = 5; r.Target = "backend:80"; r.StatusCode = 201 })
	a.Checkpoint()
	result, err := store.Query(context.Background(), accesslog.Filter{ClientID: 4, HostID: 5, State: "active"})
	if err != nil || result.Total != 1 {
		t.Fatalf("routing checkpoint not indexed: %+v %v", result, err)
	}
	a.Add(11, 19)
	a.Finish(nil)
	result, err = store.Query(context.Background(), accesslog.Filter{StatusCode: 201, Search: "你好", State: "closed"})
	if err != nil || result.Total != 1 || result.Rows[0].BytesOut != 19 {
		t.Fatalf("audit persistence: %+v %v", result, err)
	}
	unfinished := accesslog.Start(accesslog.Record{Kind: "connection", Source: "127.0.0.1:1234"})
	_ = unfinished
	store.Close()
	recovered, err := accesslog.Open(t.TempDir(), db.DB, 30)
	if err != nil {
		t.Fatal(err)
	}
	defer recovered.Close()
	result, err = recovered.Query(context.Background(), accesslog.Filter{State: "interrupted"})
	if err != nil || result.Total != 1 {
		t.Fatalf("restart recovery: %+v %v", result, err)
	}
}
