package api

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"testing"

	"github.com/djylb/nps/lib/accesslog"
	"github.com/djylb/nps/lib/file"
	webservice "github.com/djylb/nps/web/service"
)

type accessLogsContext struct{ liveContext }

func (*accessLogsContext) BaseContext() context.Context { return context.Background() }

type accessLogClients struct {
	liveClients
	calls map[int]int
}

func (s accessLogClients) Get(id int) (*file.Client, error) {
	s.calls[id]++
	return s.liveClients.Get(id)
}

func TestAccessLogsClientRemarks(t *testing.T) {
	store, err := accesslog.Open(t.TempDir(), nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	accesslog.SetDefault(store)
	defer func() { accesslog.SetDefault(nil); store.Close() }()
	for _, id := range []int{42, 42, 43, 44, -1, 0} {
		entry := accesslog.Start(accesslog.Record{Kind: "connection", ClientID: id, Source: "127.0.0.1:1000"})
		entry.Finish(nil)
	}
	remark := `办公室 <img src=x onerror=alert(1)> & "主机"`
	clients := accessLogClients{
		liveClients: liveClients{clients: map[int]*file.Client{
			42: {Id: 42, Remark: remark, VerifyKey: "private-verification-key", Cnf: &file.Config{P: "private-password"}},
			43: {Id: 43}, -1: {Id: -1, Remark: "本机"},
		}},
		calls: make(map[int]int),
	}
	app := &App{Services: webservice.Services{Clients: clients}}
	c := &accessLogsContext{}
	app.AccessLogs(c)
	data, err := json.Marshal(c.response)
	if err != nil || c.status != 200 {
		t.Fatalf("response: status=%d err=%v", c.status, err)
	}
	var result struct {
		Total int `json:"total"`
		Rows  []struct {
			ClientID     int    `json:"client_id"`
			ClientRemark string `json:"client_remark"`
		} `json:"rows"`
	}
	if err := json.Unmarshal(data, &result); err != nil {
		t.Fatal(err)
	}
	if result.Total != 6 || len(result.Rows) != 6 {
		t.Fatalf("unexpected row count: %d/%d", result.Total, len(result.Rows))
	}
	for _, row := range result.Rows {
		want := map[int]string{42: remark, -1: "本机"}[row.ClientID]
		if row.ClientRemark != want {
			t.Errorf("client %d remark=%q want=%q", row.ClientID, row.ClientRemark, want)
		}
	}
	for _, id := range []int{42, 43, 44, -1, 0} {
		if clients.calls[id] != 1 {
			t.Errorf("client %d looked up %d times", id, clients.calls[id])
		}
	}
	for _, secret := range []string{"private-verification-key", "private-password", "VerifyKey", "Cnf"} {
		if strings.Contains(string(data), secret) {
			t.Errorf("client private field leaked: %s", secret)
		}
	}
}

type accessLogFilterClients struct {
	liveClients
	rows []*file.Client
}

func (s accessLogFilterClients) List(webservice.ListClientsInput) webservice.ListClientsResult {
	return webservice.ListClientsResult{Rows: s.rows}
}
func TestAccessLogsRemarkSubstringFilter(t *testing.T) {
	store, err := accesslog.Open(t.TempDir(), nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	accesslog.SetDefault(store)
	defer func() { accesslog.SetDefault(nil); store.Close() }()
	for _, id := range []int{42, 43, 44, 45, 46} {
		a := accesslog.Start(accesslog.Record{Kind: "connection", ClientID: id, Source: "127.0.0.1:1000"})
		a.Finish(nil)
	}
	clients := map[int]*file.Client{42: {Id: 42, Remark: "杭州办公室"}, 43: {Id: 43, Remark: "备用-杭州"}, 44: {Id: 44, Remark: "Office-router"}, 45: {Id: 45, Remark: "设备%_A"}}
	rows := []*file.Client{}
	for _, client := range clients {
		rows = append(rows, client)
	}
	app := &App{Services: webservice.Services{Clients: accessLogFilterClients{liveClients: liveClients{clients: clients}, rows: rows}}}
	for _, tc := range []struct {
		name, remark, id string
		want             []int
	}{
		{"Chinese substring", "杭州", "", []int{42, 43}},
		{"case insensitive", "offICE", "", []int{44}},
		{"combined ID", "杭州", "42", []int{42}},
		{"conflicting ID", "杭州", "44", []int{}},
		{"no match", "不存在的备注", "", []int{}},
		{"literal punctuation", "%_", "", []int{45}},
		{"blank means all", "  ", "", []int{42, 43, 44, 45, 46}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &accessLogsContext{liveContext: liveContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: map[string]string{"client_remark": tc.remark, "client_id": tc.id}}}}}
			app.AccessLogs(c)
			data, err := json.Marshal(c.response)
			if err != nil || c.status != 200 {
				t.Fatalf("status=%d err=%v", c.status, err)
			}
			var result struct {
				Total int `json:"total"`
				Rows  []struct {
					ID int `json:"client_id"`
				} `json:"rows"`
			}
			if err = json.Unmarshal(data, &result); err != nil {
				t.Fatal(err)
			}
			got := map[int]bool{}
			for _, row := range result.Rows {
				got[row.ID] = true
			}
			if result.Total != len(tc.want) || len(got) != len(tc.want) {
				t.Fatalf("got=%v total=%d want=%v", got, result.Total, tc.want)
			}
			for _, id := range tc.want {
				if !got[id] {
					t.Errorf("missing client %d", id)
				}
			}
		})
	}
}

func TestAccessLogsFailureViewContractAndRemarkFilters(t *testing.T) {
	store, err := accesslog.Open(t.TempDir(), nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	accesslog.SetDefault(store)
	defer func() { accesslog.SetDefault(nil); store.Close() }()
	for i := 0; i < 251; i++ {
		entry := accesslog.Start(accesslog.Record{Kind: "connection", ClientID: 42, TunnelID: 7, Source: "127.0.0.1:1000"})
		entry.Finish(errors.New("the client 42 is not connect"))
	}
	for _, id := range []int{43, 44, 45} {
		accesslog.Start(accesslog.Record{Kind: "http", ClientID: id, Source: "127.0.0.1:1000"}).Finish(errors.New("i/o timeout"))
	}
	clients := map[int]*file.Client{42: {Id: 42, Remark: "杭州 Office", VerifyKey: "secret-verify", Cnf: &file.Config{P: "secret-password"}}, 43: {Id: 43, Remark: "Office 备用"}, 44: {Id: 44}}
	app := &App{Services: webservice.Services{Clients: accessLogFilterClients{liveClients: liveClients{clients: clients}, rows: []*file.Client{clients[42], clients[43], clients[44]}}}}
	for _, tc := range []struct {
		name, remark, id string
		groups, records  int
	}{
		{"all retained", " ", "", 4, 254},
		{"substring", "offICE", "", 2, 252},
		{"intersection", "office", "42", 1, 251},
		{"conflicting", "杭州", "43", 0, 0},
		{"no match", "not-found", "", 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := &accessLogsContext{liveContext: liveContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: map[string]string{"view": "failures", "client_remark": tc.remark, "client_id": tc.id, "limit": "1"}}}}}
			app.AccessLogs(c)
			data, err := json.Marshal(c.response)
			if err != nil || c.status != 200 {
				t.Fatalf("response: %d %v", c.status, err)
			}
			var res struct {
				Total         int
				RecordTotal   int    `json:"record_total"`
				RetainedScope string `json:"retained_scope"`
				Rows          []map[string]any
			}
			if err = json.Unmarshal(data, &res); err != nil {
				t.Fatal(err)
			}
			if res.Total != tc.groups || res.RecordTotal != tc.records || res.RetainedScope == "" {
				t.Fatalf("summary: %s", data)
			}
			if len(res.Rows) > 1 {
				t.Fatal("group pagination ignored")
			}
			for _, row := range res.Rows {
				for _, key := range []string{"source_ip", "client_id", "tunnel_id", "host_id", "kind", "failure_reason", "count", "first_at", "last_at", "client_remark", "source_country", "source_region", "source_city"} {
					if _, ok := row[key]; !ok {
						t.Errorf("missing %s in %v", key, row)
					}
				}
				if _, ok := row["error"]; ok {
					t.Fatal("aggregate exposed raw error")
				}
				if row["client_id"] == float64(42) && row["client_remark"] != "杭州 Office" {
					t.Errorf("remark projection: %v", row)
				}
			}
			if strings.Contains(string(data), "secret-verify") || strings.Contains(string(data), "secret-password") {
				t.Fatal("private client metadata exposed")
			}
		})
	}
	c := &accessLogsContext{}
	app.AccessLogs(c)
	data, _ := json.Marshal(c.response)
	if !strings.Contains(string(data), "\"failure_reason\":\"client_offline\"") {
		t.Fatalf("normal rows missing derived reason: %s", data)
	}
}

func TestAccessLogsUnknownViewRejectedAndAdministratorScope(t *testing.T) {
	c := &accessLogsContext{liveContext: liveContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: map[string]string{"view": "unknown"}}}}}
	(&App{}).AccessLogs(c)
	if c.status != 400 {
		t.Fatalf("unknown view status=%d want=400", c.status)
	}
	found := false
	for _, spec := range ProtectedActionCatalog(&App{}) {
		if spec.Name == "accesslogs" {
			found = true
			if !spec.Protected || spec.Permission != webservice.PermissionManagementAdmin {
				t.Fatalf("access logs permission weakened: %+v", spec)
			}
		}
	}
	if !found {
		t.Fatal("missing protected access logs route")
	}
}
