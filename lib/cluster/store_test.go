package cluster

import (
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"sync"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func raw(s string) json.RawMessage { return json.RawMessage(s) }
func testStore(t *testing.T, node string) *Store {
	t.Helper()
	dsn := os.Getenv("NPS_CLUSTER_TEST_DSN")
	if dsn == "" {
		t.Skip("explicit disposable NPS_CLUSTER_TEST_DSN required")
	}
	cfg, parseErr := mysql.ParseDSN(dsn)
	if parseErr != nil || !strings.HasPrefix(cfg.DBName, "nps_cluster_test_") {
		t.Fatal("refusing DSN outside explicit disposable cluster test databases")
	}
	s, err := Open(dsn, node)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.DB.Close() })
	return s
}
func reset(t *testing.T, s *Store) {
	t.Helper()
	// Cleanup is restricted to this package's tables in a disposable test database.
	var name string
	if err := s.DB.QueryRow("SELECT DATABASE()").Scan(&name); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(name, "nps_cluster_test_") {
		t.Fatal("refusing non-test database")
	}
	for _, table := range []string{"commands", "runtime", "nodes", "keys", "objects", "sequences"} {
		if _, err := s.DB.Exec("DELETE FROM nps_cluster_" + table); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := s.DB.Exec("UPDATE nps_cluster_meta SET revision=0 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
}
func mustApply(t *testing.T, s *Store, c Change) Record {
	t.Helper()
	r, e := s.Apply(c)
	if e != nil {
		t.Fatal(e)
	}
	return r
}
func count(t *testing.T, s *Store) Snapshot {
	t.Helper()
	v, e := s.Snapshot()
	if e != nil {
		t.Fatal(e)
	}
	return v
}

func TestOpenRejectsCredentialsAndInvalidNodes(t *testing.T) {
	for _, node := range []string{"", "node x", "中文", strings.Repeat("a", 65)} {
		_, err := Open("secret-user:secret-pass@tcp(localhost)/nps_cluster_test_bad", node)
		if err == nil || strings.Contains(err.Error(), "secret") {
			t.Fatalf("unsafe validation result: %v", err)
		}
	}
	_, err := Open("secret-user:secret-pass@tcp(localhost)/", "a")
	if err == nil || strings.Contains(err.Error(), "secret") {
		t.Fatalf("unsafe DSN error: %v", err)
	}
}

func TestConfigCASBatchUniquenessAndTombstones(t *testing.T) {
	a := testStore(t, "a")
	reset(t, a)
	b := testStore(t, "b")
	var wg sync.WaitGroup
	errs := make(chan error, 2)
	for i, s := range []*Store{a, b} {
		wg.Add(1)
		go func(id int, s *Store) {
			defer wg.Done()
			_, e := s.Apply(Change{Kind: "clients", ID: id, Node: s.Node, Data: raw(fmt.Sprintf(`{"Id":%d,"VerifyKey":"key%d"}`, id, id))})
			errs <- e
		}(i+1, s)
	}
	wg.Wait()
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	snap := count(t, a)
	if len(snap.Records) != 2 || snap.Revision != 2 {
		t.Fatalf("lost write: %+v", snap)
	}
	r := snap.Records[0]
	updated := mustApply(t, b, Change{Kind: r.Kind, ID: r.ID, Node: r.Node, Expected: r.Version, Data: raw(fmt.Sprintf(`{"Id":%d,"VerifyKey":"changed"}`, r.ID))})
	if updated.Version <= r.Version {
		t.Fatal("version did not increase")
	}
	if _, e := a.Apply(Change{Kind: r.Kind, ID: r.ID, Node: r.Node, Expected: r.Version, Data: r.Data}); !errors.Is(e, ErrConflict) {
		t.Fatalf("stale write: %v", e)
	}
	before := count(t, a)
	_, e := a.ApplyBatch([]Change{{Kind: "clients", ID: 3, Node: "a", Data: raw(`{"Id":3}`)}, {Kind: r.Kind, ID: r.ID, Node: r.Node, Expected: r.Version, Data: r.Data}})
	if !errors.Is(e, ErrConflict) || len(count(t, a).Records) != len(before.Records) || count(t, a).Revision != before.Revision {
		t.Fatalf("batch partially committed: %v", e)
	}
	_, e = a.ApplyBatch([]Change{{Kind: "clients", ID: 4, Node: "a", Data: raw(`{"Id":4,"VerifyKey":"dup"}`)}, {Kind: "clients", ID: 5, Node: "b", Data: raw(`{"Id":5,"VerifyKey":"dup"}`)}})
	if !errors.Is(e, ErrDuplicate) || count(t, a).Revision != before.Revision {
		t.Fatalf("duplicate batch committed: %v", e)
	}
	mustApply(t, a, Change{Kind: updated.Kind, ID: updated.ID, Node: updated.Node, Expected: updated.Version, Delete: true})
	for _, v := range []int64{0, r.Version, updated.Version} {
		if _, e = a.Apply(Change{Kind: r.Kind, ID: r.ID, Node: r.Node, Expected: v, Data: r.Data}); !errors.Is(e, ErrConflict) {
			t.Fatalf("resurrection accepted: %v", e)
		}
	}
	if count(t, a).Revision <= before.Revision {
		t.Fatal("deletion not observable")
	}
}

func TestValidationPreventsMutation(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	cases := []Change{
		{Kind: "unknown", ID: 1, Node: "a", Data: raw(`{}`)},
		{Kind: "clients", ID: -1, Node: "a", Data: raw(`{}`)},
		{Kind: "clients", ID: 1, Node: "bad node", Data: raw(`{}`)},
		{Kind: "clients", ID: 1, Node: "a", Data: raw(`{"Id":2}`)},
		{Kind: "clients", ID: 1, Node: "a", Data: raw(`no-json`)},
		{Kind: "clients", ID: 1, Node: "a", Expected: 1, Delete: true, Data: raw(`{}`)},
		{Kind: "tasks", ID: 1, Node: "a", Data: raw(`{"Client":1}`)},
		{Kind: "tasks", ID: 1, Node: "a", Data: raw(`{"Client":{"Id":"1"}}`)},
		{Kind: "hosts", ID: 1, Node: "a", Data: raw(`{"Client":{"Id":0}}`)},
	}
	for i, c := range cases {
		if _, e := s.ApplyBatch([]Change{{Kind: "clients", ID: 100, Node: "a", Data: raw(`{}`)}, c}); e == nil {
			t.Fatalf("invalid case %d accepted", i)
		}
	}
	if v := count(t, s); len(v.Records) != 0 || v.Revision != 0 {
		t.Fatal("validation mutated config")
	}
}

func TestUniqueFieldsAndSequences(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	mustApply(t, s, Change{Kind: "clients", ID: 10, Node: "a", Data: raw(`{"VerifyKey":"v","WebUserName":"u"}`)})
	for _, data := range []string{`{"VerifyKey":"v"}`, `{"WebUserName":"u"}`} {
		if _, e := s.Apply(Change{Kind: "clients", ID: 11, Node: "a", Data: raw(data)}); !errors.Is(e, ErrDuplicate) {
			t.Fatalf("duplicate accepted: %v", e)
		}
	}
	mustApply(t, s, Change{Kind: "tasks", ID: 2, Node: "a", Data: raw(`{"Password":"p","Client":{"Id":10}}`)})
	if _, e := s.Apply(Change{Kind: "tasks", ID: 3, Node: "b", Data: raw(`{"Password":"p"}`)}); !errors.Is(e, ErrDuplicate) {
		t.Fatal(e)
	}
	const n = 32
	ids := make(chan int, n)
	errs := make(chan error, n)
	var wg sync.WaitGroup
	for i := 0; i < n; i++ {
		wg.Add(1)
		go func() { defer wg.Done(); id, e := s.AllocateID("clients"); ids <- id; errs <- e }()
	}
	wg.Wait()
	close(ids)
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	seen := map[int]bool{}
	for id := range ids {
		if id <= 10 || seen[id] {
			t.Fatalf("reused ID %d", id)
		}
		seen[id] = true
	}
	if _, e := s.DB.Exec("UPDATE nps_cluster_sequences SET value=2147483647 WHERE kind='clients'"); e != nil {
		t.Fatal(e)
	}
	if _, e := s.AllocateID("clients"); e == nil {
		t.Fatal("overflow accepted")
	}
}

func TestGlobalsImportAndAtomicFailure(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	b := testStore(t, "b")
	bad := []Record{{Kind: "clients", ID: 42, Node: "b", Data: raw(`{"Id":42}`)}, {Kind: "tasks", ID: 90, Node: "b", Data: raw(`{"Client":{"Id":99}}`)}}
	if e := s.Import(bad); e == nil {
		t.Fatal("dangling reference imported")
	}
	if len(count(t, s).Records) != 0 {
		t.Fatal("partial import")
	}
	good := []Record{{Kind: "tasks", ID: 90, Node: "b", Data: raw(`{"Client":{"Id":42}}`)}, {Kind: "clients", ID: 42, Node: "b", Version: 999, Data: raw(`{"Id":42}`)}, {Kind: "global", ID: 0, Node: "a", Data: raw(`{"node":"a"}`)}, {Kind: "global", ID: 0, Node: "b", Data: raw(`{"node":"b"}`)}, {Kind: "hosts", ID: 7, Node: "a", Data: raw(`{"Client":{"Id":-1}}`)}}
	if e := s.Import(good); e != nil {
		t.Fatal(e)
	}
	for _, store := range []*Store{s, b} {
		snap := count(t, store)
		if len(snap.Records) != 4 || snap.Revision != 5 {
			t.Fatalf("bad import: %+v", snap)
		}
		for _, r := range snap.Records {
			if r.Version == 999 || r.Version <= 0 || r.Deleted || r.Kind == "global" && r.Node != store.Node {
				t.Fatal("bad imported version/scope")
			}
		}
	}
	if e := s.Import(good); !errors.Is(e, ErrConflict) {
		t.Fatalf("nonempty import: %v", e)
	}
	id, e := s.AllocateID("tasks")
	if e != nil || id <= 90 {
		t.Fatalf("import ID not seeded %d %v", id, e)
	}
}

func TestSnapshotConsistentDuringBatchWrites(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	b := testStore(t, "b")
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 20; i++ {
			_, e := b.ApplyBatch([]Change{{Kind: "clients", ID: i*2 + 1, Node: "b", Data: raw(`{}`)}, {Kind: "clients", ID: i*2 + 2, Node: "b", Data: raw(`{}`)}})
			if e != nil {
				done <- e
				return
			}
		}
		done <- nil
	}()
	for i := 0; i < 35; i++ {
		snap := count(t, s)
		if int64(len(snap.Records)) != snap.Revision || len(snap.Records)%2 != 0 {
			t.Fatalf("inconsistent snapshot: %+v", snap)
		}
	}
	if e := <-done; e != nil {
		t.Fatal(e)
	}
}

func TestRuntimeAndCommandsAreNodeScoped(t *testing.T) {
	a := testStore(t, "a")
	reset(t, a)
	b := testStore(t, "b")
	for _, s := range []*Store{a, b} {
		if e := s.Heartbeat("Node " + s.Node); e != nil {
			t.Fatal(e)
		}
		if e := s.PutRuntime("clients", 1, raw(fmt.Sprintf(`{"node":"%s"}`, s.Node))); e != nil {
			t.Fatal(e)
		}
	}
	rt, e := a.Runtime()
	if e != nil || len(rt) != 2 || rt[0].Updated.IsZero() {
		t.Fatalf("runtime: %v %+v", e, rt)
	}
	nodes, e := a.Nodes()
	if e != nil || len(nodes) != 2 || nodes[0].Seen.IsZero() {
		t.Fatalf("nodes: %v %+v", e, nodes)
	}
	if count(t, a).Revision != 0 {
		t.Fatal("runtime changed config revision")
	}
	id, e := a.Enqueue("b", "disconnect_client", "clients", 1, raw(`{}`))
	if e != nil {
		t.Fatal(e)
	}
	if cs, e := a.ClaimCommands(10); e != nil || len(cs) != 0 {
		t.Fatal("claimed other node command")
	}
	cs, e := b.ClaimCommands(10)
	if e != nil || len(cs) != 1 || cs[0].ID != id || cs[0].State != "running" {
		t.Fatalf("claim: %v %+v", e, cs)
	}
	if e := a.FinishCommand(id, ""); !errors.Is(e, ErrConflict) {
		t.Fatalf("foreign finish: %v", e)
	}
	if cs, e := b.ClaimCommands(10); e != nil || len(cs) != 0 {
		t.Fatal("running command claimed prematurely")
	}
	if _, e := a.DB.Exec("UPDATE nps_cluster_commands SET updated=TIMESTAMPADD(SECOND,-61,UTC_TIMESTAMP(6)) WHERE id=?", id); e != nil {
		t.Fatal(e)
	}
	cs, e = b.ClaimCommands(10)
	if e != nil || len(cs) != 1 {
		t.Fatal("stale command not retried")
	}
	if e := b.FinishCommand(id, "mysql://user:password@host?VerifyKey=secret"); e != nil {
		t.Fatal(e)
	}
	cmd, e := a.GetCommand(id)
	if e != nil || cmd.State != "failed" || strings.Contains(cmd.Error, "secret") || strings.Contains(cmd.Error, "password") {
		t.Fatalf("unsafe command failure: %+v %v", cmd, e)
	}
	if e := b.FinishCommand(id, ""); !errors.Is(e, ErrConflict) {
		t.Fatal("finished twice")
	}
	if _, e := a.Enqueue("a", "delete_everything", "clients", 1, nil); e == nil {
		t.Fatal("invalid action accepted")
	}
	if _, e := a.Enqueue("a", "restart_task", "clients", 1, nil); e == nil {
		t.Fatal("invalid action kind accepted")
	}
	if _, e := a.GetCommand(id + 999); !errors.Is(e, ErrNotFound) {
		t.Fatal(e)
	}
}

func TestRuntimeBatchOwnNodeAtomicAndRevisionIndependent(t *testing.T) {
	a := testStore(t, "a")
	reset(t, a)
	b := testStore(t, "b")
	if e := a.PutRuntimes([]Runtime{{Kind: "clients", ID: 1, Node: "b", Data: raw(`{"n":1}`)}, {Kind: "tasks", ID: 2, Node: "b", Data: raw(`{"n":2}`)}}); e != nil {
		t.Fatal(e)
	}
	if e := b.PutRuntime("clients", 1, raw(`{"n":3}`)); e != nil {
		t.Fatal(e)
	}
	rows, e := a.Runtime()
	if e != nil || len(rows) != 3 {
		t.Fatalf("batch isolation %v %+v", e, rows)
	}
	for _, r := range rows {
		if r.Kind == "tasks" && r.Node != "a" {
			t.Fatal("caller supplied node changed owner")
		}
	}
	if e := a.PutRuntimes([]Runtime{{Kind: "clients", ID: 5, Data: raw(`{}`)}, {Kind: "clients", ID: 6, Data: raw(`invalid`)}}); e == nil {
		t.Fatal("invalid batch accepted")
	}
	rows, e = a.Runtime()
	if e != nil || len(rows) != 3 {
		t.Fatal("runtime batch partially committed")
	}
	if count(t, a).Revision != 0 {
		t.Fatal("batch changed config revision")
	}
}

func TestConcurrentCommandClaimsNeverReturnTheSameQueuedID(t *testing.T) {
	a := testStore(t, "a")
	reset(t, a)
	b := testStore(t, "a")
	for i := 1; i <= 20; i++ {
		if _, e := a.Enqueue("a", "update_client", "clients", i, nil); e != nil {
			t.Fatal(e)
		}
	}
	results := make(chan []Command, 2)
	errs := make(chan error, 2)
	var wg sync.WaitGroup
	for _, s := range []*Store{a, b} {
		wg.Add(1)
		go func(s *Store) { defer wg.Done(); cs, e := s.ClaimCommands(20); results <- cs; errs <- e }(s)
	}
	wg.Wait()
	close(results)
	close(errs)
	for e := range errs {
		if e != nil {
			t.Fatal(e)
		}
	}
	seen := map[int64]bool{}
	for cs := range results {
		for _, c := range cs {
			if seen[c.ID] {
				t.Fatalf("command claimed twice: %d", c.ID)
			}
			seen[c.ID] = true
			if e := a.FinishCommand(c.ID, ""); e != nil {
				t.Fatal(e)
			}
			got, e := a.GetCommand(c.ID)
			if e != nil || got.State != "done" || got.Error != "" {
				t.Fatal("successful command not completed")
			}
		}
	}
	if len(seen) != 20 {
		t.Fatalf("lost queued commands: %d", len(seen))
	}
}

func TestImportFailuresLeaveEmptyStoreAndCanBeRetried(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	for _, records := range [][]Record{
		{{Kind: "clients", ID: 1, Node: "a", Data: raw(`{"VerifyKey":"x"}`)}, {Kind: "clients", ID: 2, Node: "b", Data: raw(`{"VerifyKey":"x"}`)}},
		{{Kind: "clients", ID: 1, Node: "a", Data: raw(`{}`)}, {Kind: "clients", ID: -1, Node: "a", Data: raw(`{}`)}},
		{{Kind: "clients", ID: 1, Node: "a", Data: raw(`{}`)}, {Kind: "hosts", ID: 2, Node: "a", Data: raw(`not-json`)}},
	} {
		if e := s.Import(records); e == nil {
			t.Fatal("invalid import accepted")
		}
		if snap := count(t, s); len(snap.Records) != 0 || snap.Revision != 0 {
			t.Fatal("failed import changed store")
		}
	}
	if e := s.Import([]Record{{Kind: "clients", ID: 21, Node: "b", Version: 999, Data: raw(`{}`)}}); e != nil {
		t.Fatal(e)
	}
	r := count(t, s).Records[0]
	mustApply(t, s, Change{Kind: r.Kind, ID: r.ID, Node: r.Node, Expected: r.Version, Delete: true})
	if e := s.Import([]Record{{Kind: "clients", ID: 22, Node: "b", Data: raw(`{}`)}}); !errors.Is(e, ErrConflict) {
		t.Fatal("import ignored existing tombstones")
	}
	id, e := s.AllocateID("clients")
	if e != nil || id != 22 {
		t.Fatalf("tombstone ID reused: %d %v", id, e)
	}
}

func TestOpenPreservesOtherTablesAndData(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	if _, e := s.DB.Exec("CREATE TABLE IF NOT EXISTS nps_cluster_test_sentinel(id INT PRIMARY KEY, data VARCHAR(30)) ENGINE=InnoDB"); e != nil {
		t.Fatal(e)
	}
	if _, e := s.DB.Exec("INSERT INTO nps_cluster_test_sentinel(id,data) VALUES(1,'unchanged') ON DUPLICATE KEY UPDATE data='unchanged'"); e != nil {
		t.Fatal(e)
	}
	b := testStore(t, "b")
	var value string
	if e := b.DB.QueryRow("SELECT data FROM nps_cluster_test_sentinel WHERE id=1").Scan(&value); e != nil || value != "unchanged" {
		t.Fatalf("unrelated data changed: %v", e)
	}
}
