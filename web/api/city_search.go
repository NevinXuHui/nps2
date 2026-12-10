package api

import (
	"net/http"
	"strings"

	"github.com/djylb/nps/lib/acl"
)

func (a *App) SearchCities(c Context) {
	query := strings.TrimSpace(requestString(c, "q"))
	c.SetResponseHeader("Cache-Control", "no-store")
	if len(query) > 320 {
		c.RespondJSON(http.StatusBadRequest, map[string]string{"error": "city query too long"})
		return
	}
	if query == "" {
		c.RespondJSON(http.StatusOK, []acl.CityOption{})
		return
	}
	cities, err := acl.SearchCities(query, 30)
	if err != nil {
		c.RespondJSON(http.StatusServiceUnavailable, map[string]string{"error": "city search unavailable"})
		return
	}
	if cities == nil {
		cities = []acl.CityOption{}
	}
	c.RespondJSON(http.StatusOK, cities)
}
