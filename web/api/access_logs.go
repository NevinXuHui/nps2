package api

import (
	"context"
	"strconv"
	"strings"
	"time"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/acl"
	"github.com/djylb/nps/lib/ipcountry"
	webservice "github.com/djylb/nps/web/service"
)

var accessCountryResolver ipcountry.Resolver

type accessLogCountryRow struct {
	accesslog.Record
	FailureReason     string `json:"failure_reason"`
	ClientRemark      string `json:"client_remark"`
	SourceRegion      string `json:"source_region,omitempty"`
	SourceCity        string `json:"source_city,omitempty"`
	SourceCountry     string `json:"source_country"`
	SourceCountryCode string `json:"source_country_code,omitempty"`
}

type accessLogFailureRow struct {
	accesslog.FailureRow
	ClientRemark  string `json:"client_remark"`
	SourceCountry string `json:"source_country"`
	SourceRegion  string `json:"source_region"`
	SourceCity    string `json:"source_city"`
}

// AccessLogs is administrator-only: source addresses and request paths may
// contain private application metadata across multiple clients.
func (a *App) AccessLogs(c Context) {
	view := strings.TrimSpace(requestString(c, "view"))
	if view != "" && view != "failures" {
		c.RespondJSON(400, map[string]string{"error": "invalid view"})
		return
	}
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
	if remark := strings.ToLower(strings.TrimSpace(requestString(c, "client_remark"))); remark != "" {
		f.ClientIDs = []int{}
		clients := a.Services.Clients.List(webservice.ListClientsInput{Visibility: webservice.ClientVisibility{IsAdmin: true}})
		for _, client := range clients.Rows {
			if client == nil {
				continue
			}
			client.RLock()
			matches := strings.Contains(strings.ToLower(client.Remark), remark)
			id := client.Id
			client.RUnlock()
			if matches {
				f.ClientIDs = append(f.ClientIDs, id)
			}
		}
	}
	ctx, cancel := context.WithTimeout(c.BaseContext(), 5*time.Second)
	defer cancel()
	remarks := make(map[int]string)
	clientRemark := func(id int) string {
		if remark, found := remarks[id]; found {
			return remark
		}
		remark := ""
		if client, err := a.Services.Clients.Get(id); err == nil && client != nil {
			client.RLock()
			remark = client.Remark
			client.RUnlock()
		}
		remarks[id] = remark
		return remark
	}
	if view == "failures" {
		result, err := accesslog.Default().FailureSummary(ctx, f)
		if err != nil {
			c.RespondJSON(503, map[string]string{"error": "access log storage unavailable"})
			return
		}
		ips := make([]string, len(result.Rows))
		for i, row := range result.Rows {
			ips[i] = row.SourceIP
		}
		ipFile, _, _ := acl.GeoFiles()
		countries := accessCountryResolver.Lookup(ipFile, ips)
		rows := make([]accessLogFailureRow, len(result.Rows))
		for i, row := range result.Rows {
			rows[i] = accessLogFailureRow{FailureRow: row, ClientRemark: clientRemark(row.ClientID), SourceCountry: countries[i].Name, SourceRegion: countries[i].Region, SourceCity: countries[i].City}
		}
		c.RespondJSON(200, struct {
			accesslog.FailureResult
			Rows []accessLogFailureRow `json:"rows"`
		}{FailureResult: result, Rows: rows})
		return
	}
	result, err := accesslog.Default().Query(ctx, f)
	if err != nil {
		c.RespondJSON(503, map[string]string{"error": "access log storage unavailable"})
		return
	}
	ips := make([]string, len(result.Rows))
	for i, row := range result.Rows {
		ips[i] = row.SourceIP
	}
	ipFile, _, _ := acl.GeoFiles()
	countries := accessCountryResolver.Lookup(ipFile, ips)
	rows := make([]accessLogCountryRow, len(result.Rows))
	for i, row := range result.Rows {
		rows[i] = accessLogCountryRow{Record: row, FailureReason: accesslog.FailureReason(row), ClientRemark: clientRemark(row.ClientID), SourceRegion: countries[i].Region, SourceCity: countries[i].City, SourceCountry: countries[i].Name, SourceCountryCode: countries[i].Code}
	}
	c.RespondJSON(200, struct {
		accesslog.Result
		Rows []accessLogCountryRow `json:"rows"`
	}{Result: result, Rows: rows})
}
