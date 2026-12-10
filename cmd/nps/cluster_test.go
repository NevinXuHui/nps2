package main

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/servercfg"
	"github.com/djylb/nps/lib/storage"
)

func TestClusterNodeOptInAndValidation(t *testing.T) {
	for _, tc := range []struct{ config, environment, want string }{
		{"", "", ""}, {"node152", "", "node152"}, {"node152", " node118 ", "node118"},
	} {
		got, err := resolveClusterNode(tc.config, tc.environment)
		if err != nil || got != tc.want {
			t.Fatalf("node resolution got %q, %v", got, err)
		}
	}
	for _, invalid := range []string{"bad/node", "node space", strings.Repeat("a", 65)} {
		if _, err := resolveClusterNode(invalid, ""); err == nil {
			t.Fatal("accepted invalid node")
		}
	}
}

func TestOfficialUpdateRequiresReadableConfirmedNonClusterConfiguration(t *testing.T) {
	path := filepath.Join(t.TempDir(), "nps.conf")
	for _, tc := range []struct {
		name, configuration, environment string
		missing, allowed                 bool
	}{
		{name: "broken configuration", missing: true},
		{name: "valid legacy configuration", configuration: "appname=nps\n", allowed: true},
		{name: "configured cluster", configuration: "cluster_node=node152\n"},
		{name: "environment cluster", configuration: "appname=nps\n", environment: "node118"},
		{name: "invalid node", configuration: "cluster_node=bad/node\n"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Setenv("NPS_CLUSTER_NODE", tc.environment)
			loadPath := path
			if tc.missing {
				loadPath += ".missing"
			} else if err := os.WriteFile(path, []byte(tc.configuration), 0600); err != nil {
				t.Fatal(err)
			}
			err := loadOfficialUpdateConfig(func() error { return servercfg.Load(loadPath) })
			if (err == nil) != tc.allowed {
				t.Fatal("official update mode gate accepted an unconfirmed mode or rejected confirmed legacy mode")
			}
		})
	}
}

func TestClusterRefusesFileDriverAndMissingDSN(t *testing.T) {
	for _, settings := range []storage.Settings{{Driver: "file"}, {Driver: "mysql"}} {
		if err := validateClusterSettings(settings, "node152"); err == nil {
			t.Fatal("accepted incomplete cluster bootstrap")
		}
	}
	if err := validateClusterSettings(storage.Settings{Driver: "mysql", DSN: "private-dsn"}, "node152"); err != nil {
		t.Fatal(err)
	}
}
