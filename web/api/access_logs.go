package api

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/ipcountry"
)

var accessCountryResolver ipcountry.Resolver

type accessLogCountryRow struct {
	accesslog.Record
	SourceCountry     string `json:"source_country"`
	SourceCountryCode string `json:"source_country_code,omitempty"`
}

// AccessLogs is administrator-only: source addresses and request paths may
// contain private application metadata across multiple clients.
func (a *App) AccessLogs(c Context) {
	f := accesslog.Filter{SourceIP: requestString(c, "source_ip"), Kind: requestString(c, "kind"), State: requestString(c, "state"), Search: requestString(c, "search")}
	for _, p := range []struct {
		name string
		dst  *int
	}{{"client_id", &f.ClientID}, {"tunnel_id", &f.TunnelID}, {"host_id", &f.HostID}, {"status_code", &f.StatusCode}, {"offset", &f.Offset}, {"limit", &f.Limit}} {
		v := strings.TrimSpace(requestString(c, p.name))
		if v == "" {
			continue
		}
		n, err := strconv.Atoi(v)
		if err != nil || (n < 0 && p.name != "client_id") {
			c.RespondJSON(400, map[string]string{"error": "invalid " + p.name})
			return
		}
		*p.dst = n
	}
	for _, p := range []struct {
		name string
		dst  *time.Time
	}{{"from", &f.From}, {"until", &f.Until}} {
		v := requestString(c, p.name)
		if v == "" {
			continue
		}
		t, err := time.Parse(time.RFC3339, v)
		if err != nil {
			c.RespondJSON(400, map[string]string{"error": "invalid " + p.name + "; use RFC3339"})
			return
		}
		*p.dst = t
	}
	if !f.From.IsZero() && !f.Until.IsZero() && f.From.After(f.Until) {
		c.RespondJSON(400, map[string]string{"error": "from must not be later than until"})
		return
	}
	ctx, cancel := context.WithTimeout(c.BaseContext(), 5*time.Second)
	defer cancel()
	result, err := accesslog.Default().Query(ctx, f)
	if err != nil {
		c.RespondJSON(503, map[string]string{"error": "access log storage unavailable"})
		return
	}
	ips := make([]string, len(result.Rows))
	for i, row := range result.Rows {
		ips[i] = row.SourceIP
	}
	ipFile, _ := acl.GeoFiles()
	countries := accessCountryResolver.Lookup(ipFile, ips)
	rows := make([]accessLogCountryRow, len(result.Rows))
	for i, row := range result.Rows {
		rows[i] = accessLogCountryRow{Record: row, SourceCountry: countries[i].Name, SourceCountryCode: countries[i].Code}
	}
	c.RespondJSON(200, struct {
		accesslog.Result
		Rows []accessLogCountryRow `json:"rows"`
	}{Result: result, Rows: rows})
}
