package main

import (
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

func testSource(node string, clientID int) sourceData {
	client, _ := json.Marshal(map[string]any{"Id": clientID, "VerifyKey": "key-" + node, "WebUserName": "user-" + node, "IsConnect": true, "Addr": "old-address", "Flow": map[string]any{"InletFlow": 23, "ExportFlow": 29, "FlowLimit": 31}, "ConnectionHistory": []map[string]string{{"OnlineTime": "2026-10-22 01:02:03"}}})
	return sourceData{Node: node, Data: map[string][]byte{"clients": append(append([]byte("["), client...), ']'), "tasks": []byte(`[]`), "hosts": []byte(`[]`), "global": []byte(`{"MaxConn":7,"InletFlow":43,"ExportFlow":47}`)}}
}

func TestBuildImportSeparatesConfigRuntimeAndNodeGlobals(t *testing.T) {
	a, b := testSource("node152", 1), testSource("node118", 2)
	a.Data["tasks"] = []byte(`[{"Id":10,"Client":{"Id":-1,"VerifyKey":"must-not-persist"},"Port":8080,"Flow":{"InletFlow":37,"FlowLimit":41},"RunStatus":true}]`)
	a.Data["clients"] = append(a.Data["clients"][:len(a.Data["clients"])-1], []byte(`,{"Id":-1,"VerifyKey":"localproxy","Flow":{"InletFlow":13}}]`)...)
	batch, err := buildImport([]sourceData{a, b})
	if err != nil {
		t.Fatal(err)
	}
	if len(batch.Records) != 5 || batch.Counts["clients"] != 2 || batch.Counts["global"] != 2 || batch.SkippedVirtual != 1 {
		t.Fatalf("unexpected counts: %+v", batch.Counts)
	}
	for _, r := range batch.Records {
		var fields map[string]json.RawMessage
		_ = json.Unmarshal(r.Data, &fields)
		if _, ok := fields["IsConnect"]; ok {
			t.Fatal("online state persisted as configuration")
		}
		if _, ok := fields["InletFlow"]; ok {
			t.Fatal("traffic persisted as configuration")
		}
		if r.Kind == "tasks" && string(fields["Client"]) != `{"Id":-1}` {
			t.Fatal("virtual client reference not retained as ID only")
		}
	}
	var restored bool
	for _, row := range batch.Runtime["node152"] {
		if row.Kind == "clients" && row.ID == 1 {
			restored = strings.Contains(string(row.Data), `"InletFlow":23`) && strings.Contains(string(row.Data), `"OnlineTime":"2026-10-22 01:02:03"`)
		}
	}
	if !restored {
		t.Fatal("client traffic/history baseline lost")
	}
}

func TestBuildImportRejectsDuplicateIDsKeysAndMissingReferencesWithoutSecrets(t *testing.T) {
	for _, mutation := range []func(*sourceData){
		func(b *sourceData) { b.Data["clients"] = []byte(`[{"Id":1,"VerifyKey":"another"}]`) },
		func(b *sourceData) { b.Data["clients"] = []byte(`[{"Id":2,"VerifyKey":"key-node152"}]`) },
		func(b *sourceData) {
			b.Data["clients"] = []byte(`[{"Id":2,"VerifyKey":"another","WebUserName":"user-node152"}]`)
		},
		func(b *sourceData) { b.Data["tasks"] = []byte(`[{"Id":3,"Client":{"Id":999}}]`) },
	} {
		a, b := testSource("node152", 1), testSource("node118", 2)
		mutation(&b)
		_, err := buildImport([]sourceData{a, b})
		if err == nil {
			t.Fatal("accepted inconsistent import")
		}
		if strings.Contains(err.Error(), "key-node152") || strings.Contains(err.Error(), "user-node152") {
			t.Fatal("error exposed secret or login")
		}
	}
}

func TestRestoreRuntimeRequiresExactConfiguration(t *testing.T) {
	a := testSource("node152", 1)
	batch, err := buildImport([]sourceData{a})
	if err != nil {
		t.Fatal(err)
	}
	if !sameConfiguration(batch.Records, batch.Records) {
		t.Fatal("identical configuration rejected")
	}
	changed := append(batch.Records[:0:0], batch.Records...)
	changed[0].Node = "another"
	if sameConfiguration(batch.Records, changed) {
		t.Fatal("changed owner accepted for runtime recovery")
	}
	if sameConfiguration(batch.Records, batch.Records[:1]) {
		t.Fatal("missing configuration accepted")
	}
}

func TestBuildImportRejectsRuntimeFieldsWithUnexpectedCasing(t *testing.T) {
	source := testSource("node152", 1)
	source.Data["clients"] = []byte(`[{"Id":1,"VerifyKey":"test-key","flow":{"InletFlow":99},"isconnect":true}]`)
	if _, err := buildImport([]sourceData{source}); err == nil {
		t.Fatal("runtime fields with noncanonical casing could bypass configuration sanitation")
	}
}

func TestImportOptionsAndProtectedManifest(t *testing.T) {
	o, err := parseOptions([]string{"--json-root", "snapshot"})
	if err != nil || o.Apply || o.RestoreRuntime {
		t.Fatal("default was not read-only")
	}
	if _, err := parseOptions([]string{"--json-root", "snapshot", "--apply"}); err == nil {
		t.Fatal("write mode did not require manifest")
	}
	if _, err := parseOptions([]string{"--json-root", "snapshot", "--apply", "--preflight", "--manifest", "result.json"}); err == nil {
		t.Fatal("accepted conflicting modes")
	}
	p := filepath.Join(t.TempDir(), "manifest.json")
	if err := writeManifest(p, manifest{Version: 2, Status: "configuration_imported", ConfigurationSHA256: strings.Repeat("a", 64), RuntimeSHA256: strings.Repeat("b", 64)}); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(p)
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("manifest permissions are unsafe")
	}
	m, err := readManifest(p)
	if err != nil || m.BaselineComplete || m.Status != "configuration_imported" {
		t.Fatal("incomplete baseline cannot be recovered")
	}
}

func TestBuildImportTreatsLegacyNullGlobalAsEmptyNodeSettings(t *testing.T) {
	source := testSource("node118", 1)
	source.Data["global"] = []byte("null")
	batch, err := buildImport([]sourceData{source})
	if err != nil {
		t.Fatal(err)
	}
	for _, record := range batch.Records {
		if record.Kind == "global" && string(record.Data) == "{}" {
			return
		}
	}
	t.Fatal("legacy null global did not become node-local default settings")
}

func TestBuildImportSharesRegistrationAndVerificationCredentialNamespace(t *testing.T) {
	for _, keys := range [][2]string{{"shared-credential", "shared-credential"}, {"key-node118", "other-registration"}, {"other-registration", "key-node152"}} {
		a, b := testSource("node152", 1), testSource("node118", 2)
		for i, source := range []*sourceData{&a, &b} {
			var clients []map[string]any
			_ = json.Unmarshal(source.Data["clients"], &clients)
			clients[0]["RegisterKey"] = keys[i]
			source.Data["clients"], _ = json.Marshal(clients)
		}
		if _, err := buildImport([]sourceData{a, b}); err == nil {
			t.Fatal("accepted cross-client credential collision")
		} else if strings.Contains(err.Error(), keys[0]) || strings.Contains(err.Error(), keys[1]) {
			t.Fatal("collision error exposed a credential")
		}
	}
	a := testSource("node152", 1)
	a.Data["clients"] = []byte(`[{"Id":1,"VerifyKey":"same-client-key","RegisterKey":"same-client-key"}]`)
	if _, err := buildImport([]sourceData{a}); err != nil {
		t.Fatal("same client may use its own verification key as registration key")
	}
}

func TestRecoveryManifestRejectsUnboundLegacyVersion(t *testing.T) {
	p := filepath.Join(t.TempDir(), "manifest.json")
	if err := writeManifest(p, manifest{Version: 1, Status: "configuration_imported", ConfigurationSHA256: strings.Repeat("a", 64)}); err != nil {
		t.Fatal(err)
	}
	if _, err := readManifest(p); err == nil {
		t.Fatal("legacy recovery manifest without runtime binding was accepted")
	}
}
