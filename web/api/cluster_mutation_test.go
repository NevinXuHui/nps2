package api

import (
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"strconv"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
)

type mutationTestStore struct {
	file.ClusterBackend
	records   []cluster.Record
	changes   []cluster.Change
	commands  []cluster.Command
	failAfter int
}

func (s *mutationTestStore) Snapshot() (cluster.Snapshot, error) {
	return cluster.Snapshot{Records: s.records}, nil
}
func (s *mutationTestStore) ApplyBatch(changes []cluster.Change) ([]cluster.Record, error) {
	s.changes = append(s.changes, changes...)
	out := make([]cluster.Record, 0, len(changes))
	for _, c := range changes {
		out = append(out, cluster.Record{Kind: c.Kind, ID: c.ID, Node: c.Node, Version: c.Expected + 1, Data: c.Data, Deleted: c.Delete})
	}
	return out, nil
}
func (s *mutationTestStore) Enqueue(node, action, kind string, id int, payload json.RawMessage) (int64, error) {
	if s.failAfter >= 0 && len(s.commands) >= s.failAfter {
		return 0, errors.New("queue unavailable")
	}
	commandID := int64(len(s.commands) + 1)
	s.commands = append(s.commands, cluster.Command{ID: commandID, Node: node, Action: action, Kind: kind, ObjectID: id, State: "queued"})
	return commandID, nil
}
func mutationAPIFixture(t *testing.T) (*mutationTestStore, *file.DbUtils) {
	t.Helper()
	store := &mutationTestStore{failAfter: -1}
	for _, record := range []struct {
		kind string
		id   int
		data string
	}{
		{"clients", 1, `{"Id":1,"VerifyKey":"old-key","Cnf":{},"Flow":{"InletFlow":12},"Status":true}`},
		{"clients", 4, `{"Id":4,"VerifyKey":"other-key","Cnf":{},"Flow":{},"Status":true}`},
		{"tasks", 2, `{"Id":2,"Client":{"Id":1},"Mode":"tcp","Port":18080,"Status":true,"Target":{},"Flow":{}}`},
		{"hosts", 3, `{"Id":3,"Client":{"Id":1},"Host":"old.example","Scheme":"all","Location":"/","Target":{},"Flow":{}}`},
	} {
		store.records = append(store.records, cluster.Record{Kind: record.kind, ID: record.id, Node: "b", Version: 10, Data: json.RawMessage(record.data)})
	}
	records := store.records
	store.records = nil
	db := file.New(t.TempDir())
	if err := db.JsonDb.ConfigureCluster(store, "a"); err != nil {
		t.Fatal(err)
	}
	store.records = records
	if err := db.JsonDb.ClusterSync(); err != nil {
		t.Fatal(err)
	}
	return store, db
}

type mutationContext struct{ clusterSettingsContext }

func (c *mutationContext) Bool(key string, _ ...bool) bool {
	v, _ := strconv.ParseBool(c.String(key))
	return v
}
func mutationContextFor(admin bool, values map[string]string) *mutationContext {
	return &mutationContext{clusterSettingsContext{liveContext: liveContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{admin: admin, values: values}}}}}
}
func mutationResponse(t *testing.T, c *mutationContext) map[string]any {
	t.Helper()
	b, err := json.Marshal(c.response)
	if err != nil {
		t.Fatal(err)
	}
	var out map[string]any
	if err = json.Unmarshal(b, &out); err != nil {
		t.Fatal(err)
	}
	return out
}
func mutationApp(db *file.DbUtils) *App {
	app := NewWithOptions(nil, Options{Store: db, ConfigProvider: func() *servercfg.Snapshot { return &servercfg.Snapshot{} }})
	return app
}
func TestClusterMutationOutcomes(t *testing.T) {
	if os.Getenv("NPS_WEB_MUTATION_TEST") != "1" {
		cmd := exec.Command(os.Args[0], "-test.run=^TestClusterMutationOutcomes$", "-test.v")
		cmd.Env = append(os.Environ(), "NPS_WEB_MUTATION_TEST=1")
		out, err := cmd.CombinedOutput()
		if err != nil {
			t.Fatalf("%v\n%s", err, out)
		}
		t.Log(string(out))
		return
	}
	t.Run("nonadmin reset rejected before any save or command", func(t *testing.T) {
		store, db := mutationAPIFixture(t)
		c := mutationContextFor(false, map[string]string{"id": "1", "expected_revision": "10", "remark": "must not save", "flow_reset": "1"})
		mutationApp(db).EditClient(c)
		if c.status != 403 || len(store.changes) != 0 || len(store.commands) != 0 {
			t.Fatalf("unauthorized reset status=%d changes=%d commands=%d response=%+v", c.status, len(store.changes), len(store.commands), c.response)
		}
	})
	for _, kind := range []string{"client", "tunnel", "host"} {
		for _, fail := range []bool{false, true} {
			t.Run(kind+" edit outcome queue_failure="+strconv.FormatBool(fail), func(t *testing.T) {
				store, db := mutationAPIFixture(t)
				if fail {
					store.failAfter = 0
				}
				values := map[string]string{"id": "1", "expected_revision": "10", "flow_reset": "1", "vkey": "old-key"}
				a := mutationApp(db)
				handler := a.EditClient
				if kind == "tunnel" {
					values["id"] = "2"
					values["port"] = "18080"
					values["type"] = "tcp"
					values["client_id"] = "1"
					handler = a.EditTunnel
				}
				if kind == "host" {
					values["id"] = "3"
					values["host"] = "old.example"
					values["location"] = "/"
					values["scheme"] = "all"
					values["client_id"] = "1"
					handler = a.EditHost
				}
				c := mutationContextFor(true, values)
				handler(c)
				response := mutationResponse(t, c)
				if len(store.changes) != 1 || response["configuration_committed"] != true || response["revision"] != float64(11) {
					t.Fatalf("lost committed config outcome: %+v changes=%+v", response, store.changes)
				}
				if fail {
					if response["state"] != "partial" || response["status"] != float64(0) || !strings.Contains(response["msg"].(string), "configuration committed") {
						t.Fatalf("partial config success hidden: %+v", response)
					}
				} else {
					ids, ok := response["command_ids"].([]any)
					if response["state"] != "queued" || !ok || len(ids) != 1 || ids[0] != float64(1) {
						t.Fatalf("reset receipt lost: %+v", response)
					}
				}
			})
		}
	}
	t.Run("plain edit commits without runtime command", func(t *testing.T) {
		store, db := mutationAPIFixture(t)
		c := mutationContextFor(true, map[string]string{"id": "1", "expected_revision": "10", "vkey": "old-key", "register_key": "old-key"})
		mutationApp(db).EditClient(c)
		response := mutationResponse(t, c)
		if response["configuration_committed"] != true || response["revision"] != float64(11) || response["state"] != "committed" || len(store.commands) != 0 {
			t.Fatalf("plain edit outcome: %+v", response)
		}
		client, _ := db.GetClient(1)
		if client.VerifyKey != "old-key" || client.RegisterKey != "old-key" {
			t.Fatal("same client credential alias changed")
		}
	})
	t.Run("client disable preserves committed version when disconnect queue fails", func(t *testing.T) {
		store, db := mutationAPIFixture(t)
		store.failAfter = 0
		c := mutationContextFor(true, map[string]string{"id": "1", "expected_revision": "10", "status": "0"})
		mutationApp(db).ChangeClientStatus(c)
		response := mutationResponse(t, c)
		if response["configuration_committed"] != true || response["revision"] != float64(11) || response["state"] != "partial" {
			t.Fatalf("disable hid partial outcome: %+v", response)
		}
	})
	for _, failAfter := range []int{-1, 1} {
		t.Run("all client flows queue multiple receipts "+strconv.Itoa(failAfter), func(t *testing.T) {
			store, db := mutationAPIFixture(t)
			store.failAfter = failAfter
			c := mutationContextFor(true, map[string]string{"id": "0", "mode": "flow"})
			mutationApp(db).ClearClient(c)
			response := mutationResponse(t, c)
			ids, ok := response["command_ids"].([]any)
			want := 3
			state := "queued"
			if failAfter == 1 {
				want = 1
				state = "partial"
			}
			if !ok || len(ids) != want || response["state"] != state || len(store.changes) != 0 {
				t.Fatalf("all-flow receipts lost: %+v commands=%+v", response, store.commands)
			}
		})
	}
}
