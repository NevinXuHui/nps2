package routers

import (
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/servercfg"
	webapi "github.com/djylb/nps/web/api"
	"github.com/gin-gonic/gin"
)

func TestAccessLogsAdministratorOnly(t *testing.T) {
	gin.SetMode(gin.TestMode)
	store, err := accesslog.Open(t.TempDir(), nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	accesslog.SetDefault(store)
	defer func() { accesslog.SetDefault(nil); store.Close() }()
	a := accesslog.Start(accesslog.Record{Kind: "connection", ClientID: 42, Source: "127.0.0.1:1000"})
	a.Finish(nil)
	state := NewState(webapi.NewWithOptions(&servercfg.Snapshot{}, webapi.Options{Store: resetTestDB(t)}))
	r := gin.New()
	group := r.Group("")
	group.Use(func(c *gin.Context) {
		switch c.GetHeader("X-Test-Role") {
		case "admin":
			setActor(c, webapi.AdminActorWithFallback("admin", "admin"))
		case "user":
			setActor(c, webapi.UserActor("user", []int{42}))
		default:
			setActor(c, webapi.AnonymousActor())
		}
	})
	registerProtectedRoutes(group, state)
	for _, path := range []string{"/api/v1/global/accesslogs", "/global/accesslogs/data"} {
		for _, role := range []string{"admin", "user", "anonymous"} {
			req := httptest.NewRequest(http.MethodGet, path+"?client_id=42", nil)
			req.Header.Set("X-Test-Role", role)
			res := httptest.NewRecorder()
			r.ServeHTTP(res, req)
			if role != "admin" {
				want := http.StatusForbidden
				if role == "anonymous" {
					want = http.StatusUnauthorized
					if path == "/global/accesslogs/data" {
						want = http.StatusFound
					}
				}
				if res.Code != want {
					t.Fatalf("%s %s: %d", path, role, res.Code)
				}
				continue
			}
			var got accesslog.Result
			if res.Code != 200 || json.Unmarshal(res.Body.Bytes(), &got) != nil || got.Total != 1 {
				t.Fatalf("admin response: %d %s", res.Code, res.Body.String())
			}
			var countryResponse struct {
				Rows []struct {
					SourceCountry string `json:"source_country"`
				} `json:"rows"`
			}
			if err := json.Unmarshal(res.Body.Bytes(), &countryResponse); err != nil || len(countryResponse.Rows) != 1 || countryResponse.Rows[0].SourceCountry != "本机" {
				t.Fatalf("country response: %s", res.Body.String())
			}
		}
	}
	for _, query := range []string{"limit=-1", "host_id=bad", "from=bad", "from=2026-10-24T00:00:00Z&until=2026-10-23T00:00:00Z"} {
		req := httptest.NewRequest("GET", "/api/v1/global/accesslogs?"+query, nil)
		req.Header.Set("X-Test-Role", "admin")
		res := httptest.NewRecorder()
		r.ServeHTTP(res, req)
		if res.Code != 400 {
			t.Fatalf("invalid query %s: %d", query, res.Code)
		}
	}
}
