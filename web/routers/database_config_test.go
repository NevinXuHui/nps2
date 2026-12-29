package routers

import (
	"encoding/json"
	"net/http/httptest"
	"net/url"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/runenv"
	"github.com/djylb/nps/lib/servercfg"
	webapi "github.com/djylb/nps/web/api"
	"github.com/gin-gonic/gin"
)

func TestDatabaseConfigurationSecurityAndPersistence(t *testing.T) {
	gin.SetMode(gin.TestMode)
	root := t.TempDir()
	os.Mkdir(filepath.Join(root, "conf"), 0700)
	previous := runenv.ConfPath
	runenv.ConfPath = root
	t.Cleanup(func() { runenv.ConfPath = previous })
	cfg := &servercfg.Snapshot{Storage: servercfg.StorageConfig{Driver: "mysql", DSN: "test-user:never-return-this-password@tcp(127.0.0.1:3307)/test_database"}}
	app := webapi.NewWithOptions(cfg, webapi.Options{Store: resetTestDB(t), ConfigProvider: func() *servercfg.Snapshot { return cfg }})
	state := NewState(app)
	router := gin.New()
	group := router.Group("")
	group.Use(func(c *gin.Context) {
		switch c.GetHeader("X-Test-Role") {
		case "admin":
			setActor(c, webapi.AdminActorWithFallback("admin", "admin"))
		case "user":
			setActor(c, webapi.UserActor("user", []int{1}))
		default:
			setActor(c, webapi.AnonymousActor())
		}
	})
	registerProtectedRoutes(group, state)
	request := func(method, path, role string, data url.Values) *httptest.ResponseRecorder {
		req := httptest.NewRequest(method, path, strings.NewReader(data.Encode()))
		req.Header.Set("X-Test-Role", role)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		res := httptest.NewRecorder()
		router.ServeHTTP(res, req)
		return res
	}
	for _, endpoint := range []struct{ method, path string }{{"GET", "/api/v1/global/database"}, {"POST", "/api/v1/global/database/test"}, {"POST", "/api/v1/global/database/save"}} {
		for _, role := range []string{"anonymous", "user"} {
			res := request(endpoint.method, endpoint.path, role, url.Values{"driver": {"file"}})
			want := 403
			if role == "anonymous" {
				want = 401
			}
			if res.Code != want {
				t.Fatalf("%s %s: %d %s", endpoint.path, role, res.Code, res.Body.String())
			}
		}
	}
	path := filepath.Join(root, "conf", "storage.json")
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("unauthorized request wrote config")
	}
	res := request("GET", "/api/v1/global/database", "admin", nil)
	if res.Code != 200 || strings.Contains(res.Body.String(), "never-return-this-password") {
		t.Fatalf("unsafe response: %d %s", res.Code, res.Body.String())
	}
	var body map[string]any
	if err := json.Unmarshal(res.Body.Bytes(), &body); err != nil {
		t.Fatal(err)
	}
	saved := body["saved"].(map[string]any)
	if saved["password_set"] != true || saved["database"] != "test_database" {
		t.Fatal("incorrect config description")
	}
	res = request("POST", "/api/v1/global/database/test", "admin", url.Values{"driver": {"file"}})
	if res.Code != 200 {
		t.Fatalf("test response: %d %s", res.Code, res.Body.String())
	}
	if _, err := os.Stat(path); !os.IsNotExist(err) {
		t.Fatal("test request wrote config")
	}
	res = request("POST", "/api/v1/global/database/save", "admin", url.Values{"driver": {"file"}})
	if res.Code != 200 {
		t.Fatalf("save: %d %s", res.Code, res.Body.String())
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	res = request("POST", "/api/v1/global/database/save", "admin", url.Values{"driver": {"mysql"}, "host": {"127.0.0.1"}, "port": {"0"}, "database": {"test"}, "username": {"user"}, "tls": {"false"}})
	if res.Code != 400 {
		t.Fatalf("invalid save: %d", res.Code)
	}
	after, _ := os.ReadFile(path)
	if string(after) != string(before) {
		t.Fatal("failed save changed previous config")
	}
	if cfg.Storage.Driver != "mysql" {
		t.Fatal("saving config changed runtime configuration")
	}
}
