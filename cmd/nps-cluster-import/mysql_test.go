package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/cluster"
	"github.com/djylb/nps/lib/storage"
	"github.com/go-sql-driver/mysql"
)

func TestMySQLPreflightImportAndExplicitRuntimeRecovery(t *testing.T) {
	dsn := os.Getenv("NPS_CLUSTER_TEST_DSN")
	if dsn == "" {
		t.Skip("explicit disposable test DSN required")
	}
	cfg, err := mysql.ParseDSN(dsn)
	if err != nil || !strings.HasPrefix(cfg.DBName, "nps_cluster_test_") {
		t.Fatal("refusing non-test database")
	}
	store, err := cluster.Open(dsn, "node152")
	if err != nil {
		t.Fatal(err)
	}
	defer store.DB.Close()
	// Test cleanup is restricted to cluster-owned tables in the explicit disposable DB.
	for _, table := range []string{"commands", "runtime", "nodes", "keys", "objects", "sequences"} {
		if _, err := store.DB.Exec("DELETE FROM nps_cluster_" + table); err != nil {
			t.Fatal("cannot reset disposable test tables")
		}
	}
	if _, err := store.DB.Exec("UPDATE nps_cluster_meta SET revision=0 WHERE id=1"); err != nil {
		t.Fatal(err)
	}
	legacy, err := storage.Open(dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer legacy.DB.Close()
	a, b := testSource("node152", 1), testSource("node118", 2)
	for _, kind := range kinds {
		if err := legacy.Save(kind, a.Data[kind]); err != nil {
			t.Fatal("cannot prepare legacy test snapshot")
		}
	}
	root := t.TempDir()
	if err := os.Mkdir(filepath.Join(root, "conf"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, kind := range kinds {
		if err := os.WriteFile(filepath.Join(root, "conf", kind+".json"), b.Data[kind], 0600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("NPS_IMPORT_TEST_LEGACY_DSN", dsn)
	t.Setenv("NPS_IMPORT_TEST_TARGET_DSN", dsn)
	args := []string{"--json-root", root, "--legacy-dsn-env", "NPS_IMPORT_TEST_LEGACY_DSN", "--target-dsn-env", "NPS_IMPORT_TEST_TARGET_DSN"}
	var output bytes.Buffer
	// Importer rejects the same credential namespace as shared storage, before writes.
	for _, register := range []string{"key-node152", "shared-registration"} {
		var left, right []map[string]any
		_ = json.Unmarshal(a.Data["clients"], &left)
		_ = json.Unmarshal(b.Data["clients"], &right)
		right[0]["RegisterKey"] = register
		if register == "shared-registration" {
			left[0]["RegisterKey"] = register
		}
		ldata, _ := json.Marshal(left)
		rdata, _ := json.Marshal(right)
		if err := legacy.Save("clients", ldata); err != nil {
			t.Fatal("cannot prepare test credential conflict")
		}
		if err := os.WriteFile(filepath.Join(root, "conf", "clients.json"), rdata, 0600); err != nil {
			t.Fatal(err)
		}
		if err := run(args, &output); err == nil || strings.Contains(err.Error(), register) {
			t.Fatal("credential conflict was accepted or leaked")
		}
		snapshot, err := store.Snapshot()
		if err != nil || len(snapshot.Records) != 0 || snapshot.Revision != 0 {
			t.Fatal("rejected credential preflight changed target")
		}
	}
	if err := legacy.Save("clients", a.Data["clients"]); err != nil {
		t.Fatal("cannot restore test source")
	}
	if err := os.WriteFile(filepath.Join(root, "conf", "clients.json"), b.Data["clients"], 0600); err != nil {
		t.Fatal(err)
	}
	if err := run(args, &output); err != nil {
		t.Fatal(err)
	}
	snapshot, err := store.Snapshot()
	if err != nil || len(snapshot.Records) != 0 || snapshot.Revision != 0 {
		t.Fatal("read-only preflight changed cluster storage")
	}
	var preflight manifest
	if json.Unmarshal(output.Bytes(), &preflight) != nil || preflight.Counts["clients"] != 2 || preflight.BaselineComplete {
		t.Fatal("invalid preflight result")
	}
	path := filepath.Join(root, "import-manifest.json")
	if err := run(append(append([]string{}, args...), "--apply", "--manifest", path), &output); err != nil {
		t.Fatal(err)
	}
	m, err := readManifest(path)
	if err != nil || !m.BaselineComplete || m.Status != "complete" {
		t.Fatal("import did not persist completion marker")
	}
	rows, err := store.Runtime()
	if err != nil || len(rows) != 4 {
		t.Fatal("node baselines were not imported")
	}
	owners := map[string]int{}
	for _, r := range rows {
		owners[r.Node]++
	}
	if owners["node152"] != 2 || owners["node118"] != 2 {
		t.Fatal("runtime baseline ownership changed")
	}
	if err := run(append(append([]string{}, args...), "--apply", "--manifest", path), &output); err == nil {
		t.Fatal("duplicate apply accepted")
	}
	// Simulate an interrupted baseline, preserving imported configuration.
	m.BaselineComplete = false
	m.Status = "configuration_imported"
	if err := writeManifest(path, m); err != nil {
		t.Fatal(err)
	}
	recovery := append(append([]string{}, args...), "--restore-runtime-only", "--manifest", path)
	for _, field := range []string{"Flow", "ConnectionHistory", "LastOnlineTime"} {
		for _, node := range []string{"node152", "node118"} {
			t.Run("reject changed "+node+" "+field, func(t *testing.T) {
				original := a.Data["clients"]
				if node == "node118" {
					original = b.Data["clients"]
				}
				var clients []map[string]any
				_ = json.Unmarshal(original, &clients)
				switch field {
				case "Flow":
					clients[0]["Flow"].(map[string]any)["InletFlow"] = float64(777)
				case "ConnectionHistory":
					clients[0][field] = []map[string]string{{"OnlineTime": "2026-10-23 03:04:05"}}
				case "LastOnlineTime":
					clients[0][field] = "2026-10-23 03:04:05"
				}
				changed, _ := json.Marshal(clients)
				setSource := func(data []byte) {
					if node == "node152" {
						if err := legacy.Save("clients", data); err != nil {
							t.Fatal("cannot update test legacy runtime")
						}
					} else if err := os.WriteFile(filepath.Join(root, "conf", "clients.json"), data, 0600); err != nil {
						t.Fatal(err)
					}
				}
				setSource(changed)
				defer setSource(original)
				if err := writeManifest(path, m); err != nil {
					t.Fatal(err)
				}
				before, err := store.Runtime()
				if err != nil {
					t.Fatal(err)
				}
				if err := run(recovery, &output); err == nil {
					t.Error("runtime-only source change accepted for recovery")
				}
				after, err := store.Runtime()
				if err != nil || !reflect.DeepEqual(before, after) {
					t.Error("rejected recovery changed target runtime")
				}
			})
		}
	}
	if err := writeManifest(path, m); err != nil {
		t.Fatal(err)
	}
	if err := run(recovery, &output); err != nil {
		t.Fatal(err)
	}
	m, err = readManifest(path)
	if err != nil || !m.BaselineComplete {
		t.Fatal("explicit runtime recovery did not complete")
	}
	m.BaselineComplete = false
	m.Status = "configuration_imported"
	if err := writeManifest(path, m); err != nil {
		t.Fatal(err)
	}
	snapshot, err = store.Snapshot()
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range snapshot.Records {
		if record.Kind == "clients" {
			_, err = store.Apply(cluster.Change{Kind: record.Kind, ID: record.ID, Node: "changed-owner", Expected: record.Version, Data: record.Data})
			if err != nil {
				t.Fatal(err)
			}
			break
		}
	}
	if err := run(recovery, &output); err == nil {
		t.Fatal("runtime recovery accepted divergent imported configuration")
	}
}
