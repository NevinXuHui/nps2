package storage

import (
	"context"
	"database/sql"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"

	"github.com/go-sql-driver/mysql"
)

func TestConnectionConfigPrecedencePrivacyAndPasswordRetention(t *testing.T) {
	root := t.TempDir()
	os.Mkdir(filepath.Join(root, "conf"), 0700)
	t.Setenv("NPS_CONFIG_TEST_DSN", "user:existing-secret@tcp(127.0.0.1:3307)/kiro_rs?charset=utf8mb4&readTimeout=4s")
	defaults := Settings{Driver: "mysql", DSN: "other:ignored@tcp(localhost:3306)/other"}
	base, err := Resolve(root, defaults, "NPS_CONFIG_TEST_DSN")
	if err != nil {
		t.Fatal(err)
	}
	if base.Source != "environment" {
		t.Fatal("environment precedence lost")
	}
	view, err := Describe(base)
	if err != nil {
		t.Fatal(err)
	}
	b, _ := json.Marshal(view)
	if strings.Contains(string(b), "existing-secret") || !view.PasswordSet || view.Port != 3307 {
		t.Fatalf("unsafe/incorrect view: %s", b)
	}
	in := ConnectionInput{Driver: "mysql", Host: "::1", Port: 3308, Username: "new-user", Database: "new-db", TLS: "true"}
	next, err := Build(base, in)
	if err != nil {
		t.Fatal(err)
	}
	c, err := mysql.ParseDSN(next.DSN)
	if err != nil {
		t.Fatal(err)
	}
	if c.Passwd != "existing-secret" || c.Addr != "[::1]:3308" || c.ReadTimeout.String() != "4s" {
		t.Fatal("password, IPv6, or advanced parameters lost")
	}
	if err = writeSettings(root, next); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(filepath.Join(root, "conf", "storage.json"))
	if err != nil || info.Mode().Perm() != 0600 {
		t.Fatal("credentials file must be private")
	}
	loaded, err := Resolve(root, defaults, "NPS_CONFIG_TEST_DSN")
	if err != nil || loaded.Source != "web" || !Equivalent(loaded, next) {
		t.Fatal("saved settings did not override environment")
	}
	in.Password = "replaced-secret"
	changed, err := Build(loaded, in)
	if err != nil {
		t.Fatal(err)
	}
	c, _ = mysql.ParseDSN(changed.DSN)
	if c.Passwd != "replaced-secret" {
		t.Fatal("password replacement failed")
	}
	in.ClearPassword = true
	cleared, err := Build(loaded, in)
	if err != nil {
		t.Fatal(err)
	}
	c, _ = mysql.ParseDSN(cleared.DSN)
	if c.Passwd != "" {
		t.Fatal("explicit password clear failed")
	}
	if Equivalent(base, next) {
		t.Fatal("changed connection did not require restart")
	}
	if !Equivalent(Settings{Driver: "file"}, Settings{Driver: "file", DSN: next.DSN}) {
		t.Fatal("inactive mysql credentials require file-mode restart")
	}
}

func TestInvalidDatabaseEditPreservesConfiguration(t *testing.T) {
	root := t.TempDir()
	dir := filepath.Join(root, "conf")
	os.Mkdir(dir, 0700)
	initial := Settings{Driver: "file"}
	if err := writeSettings(root, initial); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(filepath.Join(dir, "storage.json"))
	for _, in := range []ConnectionInput{
		{Driver: "other"},
		{Driver: "mysql", Host: "127.0.0.1", Port: 0, Database: "db", Username: "user", TLS: "false"},
		{Driver: "mysql", Host: "127.0.0.1", Port: 3306, Database: "", Username: "user", TLS: "false"},
		{Driver: "mysql", Host: "127.0.0.1", Port: 3306, Database: "db", Username: "user", TLS: "skip-verify"},
	} {
		if _, err := Configure(context.Background(), root, initial, "", in, true); err == nil {
			t.Fatal("invalid settings saved")
		}
		after, _ := os.ReadFile(filepath.Join(dir, "storage.json"))
		if string(after) != string(before) {
			t.Fatal("failed save replaced configuration")
		}
	}
	if _, err := Configure(context.Background(), root, initial, "", ConnectionInput{Driver: "file"}, false); err != nil {
		t.Fatal(err)
	}
	after, _ := os.ReadFile(filepath.Join(dir, "storage.json"))
	if string(after) != string(before) {
		t.Fatal("test connection changed configuration")
	}
	os.WriteFile(filepath.Join(dir, "storage.json"), []byte("broken"), 0600)
	if _, err := Resolve(root, initial, ""); err == nil {
		t.Fatal("corrupt saved config silently fell back")
	}
}

func TestConcurrentConfigSavesRemainComplete(t *testing.T) {
	root := t.TempDir()
	os.Mkdir(filepath.Join(root, "conf"), 0700)
	var wg sync.WaitGroup
	for range 10 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			_, err := Configure(context.Background(), root, Settings{Driver: "file"}, "", ConnectionInput{Driver: "file"}, true)
			if err != nil {
				t.Error(err)
			}
		}()
	}
	wg.Wait()
	if _, err := Resolve(root, Settings{}, ""); err != nil {
		t.Fatal(err)
	}
}

func TestConfigureMySQLConnectionOnly(t *testing.T) {
	dsn := os.Getenv("NPS_TEST_MYSQL_DSN")
	if dsn == "" {
		t.Skip("requires disposable MySQL integration database")
	}
	c, err := mysql.ParseDSN(dsn)
	if err != nil {
		t.Fatal(err)
	}
	db, err := sql.Open("mysql", dsn)
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	var tablesBefore, tablesAfter int
	if err = db.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()").Scan(&tablesBefore); err != nil {
		t.Fatal(err)
	}
	base := Settings{Driver: "mysql", DSN: dsn}
	view, err := Describe(base)
	if err != nil {
		t.Fatal(err)
	}
	root := t.TempDir()
	os.Mkdir(filepath.Join(root, "conf"), 0700)
	input := ConnectionInput{Driver: "mysql", Host: view.Host, Port: view.Port, Database: view.Database, Username: view.Username, TLS: "false"}
	next, err := Configure(context.Background(), root, base, "", input, false)
	if err != nil {
		t.Fatal(err)
	}
	if _, err = os.Stat(filepath.Join(root, "conf", "storage.json")); !os.IsNotExist(err) {
		t.Fatal("test connection persisted configuration")
	}
	if !Equivalent(base, next) {
		t.Fatal("unchanged connection changed")
	}
	if _, err = Configure(context.Background(), root, base, "", input, true); err != nil {
		t.Fatal(err)
	}
	before, _ := os.ReadFile(filepath.Join(root, "conf", "storage.json"))
	input.Password = "invalid-" + c.Passwd
	if _, err = Configure(context.Background(), root, base, "", input, true); err == nil {
		t.Fatal("invalid credentials saved")
	}
	after, _ := os.ReadFile(filepath.Join(root, "conf", "storage.json"))
	if string(after) != string(before) {
		t.Fatal("failed authentication replaced saved credentials")
	}
	if err = db.QueryRow("SELECT COUNT(*) FROM information_schema.TABLES WHERE TABLE_SCHEMA=DATABASE()").Scan(&tablesAfter); err != nil {
		t.Fatal(err)
	}
	if tablesBefore != tablesAfter {
		t.Fatal("connection test created or modified schema")
	}
}
