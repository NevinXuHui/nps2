package routers

import (
	"net/http"
	"path/filepath"
	"testing"

	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/servercfg"
	webservice "github.com/djylb/nps/web/service"
	"github.com/gin-gonic/gin"
)

func TestCitySearchRequiresLogin(t *testing.T) {
	configPath := writeTestConfig(t, "nps.conf", "web_base_url=/nps\nweb_username=admin\nweb_password=secret\n")
	if err := servercfg.Load(configPath); err != nil {
		t.Fatal(err)
	}
	oldIP, oldSite, oldASN := acl.GeoFiles()
	t.Cleanup(func() { acl.SetGeoData(oldIP, oldSite, oldASN) })
	acl.SetGeoData(filepath.Join(t.TempDir(), "missing.dat"), "", "")
	gin.SetMode(gin.TestMode)
	handler := mustInit(t, resetTestDB(t))
	path := "/nps/api/v1/index/cities?q=杭州"
	if got := performFormRequest(handler, http.MethodGet, path, nil, nil).Code; got != http.StatusUnauthorized {
		t.Errorf("anonymous city search = %d, want 401", got)
	}
	cookies := sessionCookiesFromIdentity(t, servercfg.Current(), (&webservice.SessionIdentity{
		Version: webservice.SessionIdentityVersion, Authenticated: true, IsAdmin: true,
		Kind: "admin", Provider: "test", SubjectID: "admin:admin", Username: "admin", Roles: []string{webservice.RoleAdmin},
	}).Normalize())
	if got := performFormRequest(handler, http.MethodGet, path, cookies, nil).Code; got != http.StatusServiceUnavailable {
		t.Errorf("city search without database = %d, want 503", got)
	}
}
