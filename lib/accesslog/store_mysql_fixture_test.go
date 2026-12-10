package accesslog

import (
	"context"
	"database/sql"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"github.com/go-sql-driver/mysql"
	"os"
	"strings"
	"testing"
	"time"
)

func TestQueryMySQLTextFiltersMatchFileSemantics(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	records := []Record{
		{ID: "1", Kind: "connection", State: "error", Error: "the client 42 is not connect", SourceIP: "2001:db8::a", StartedAt: base},
		{ID: "2", Kind: "http", State: "error", Target: "Target", Domain: "Domain", Path: "/P", Method: "GET", Error: "i/o timeout", StartedAt: base.Add(time.Second)},
		{ID: "3", Kind: "http", State: "closed", Target: "literal%_target", StartedAt: base.Add(2 * time.Second)},
		{ID: "4", Kind: "http", State: "error", Error: "tímeout", StartedAt: base.Add(3 * time.Second)},
	}
	mysqlStore := &Store{db: mysqlFixtureDB(t, records)}
	fileStore := testStore(t)
	for _, r := range records {
		fileStore.save(r)
	}
	for _, tc := range []struct {
		name   string
		filter Filter
	}{
		{"all", Filter{}},
		{"uppercase kind", Filter{Kind: "HTTP"}},
		{"uppercase state", Filter{State: "ERROR"}},
		{"uppercase source", Filter{SourceIP: "2001:DB8::A"}},
		{"kind trailing space", Filter{Kind: "http "}},
		{"state trailing space", Filter{State: "error "}},
		{"source trailing space", Filter{SourceIP: "2001:db8::a "}},
		{"missing field separators", Filter{Search: "    the client"}},
		{"case insensitive search", Filter{Search: "TIMEOUT"}},
		{"cross field search", Filter{Search: "target domain"}},
		{"literal punctuation", Filter{Search: "%_"}},
		{"accent is literal", Filter{Search: "tímeout"}},
		{"pagination", Filter{State: "error", Limit: 1, Offset: 1}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := mysqlStore.Query(context.Background(), tc.filter)
			if err != nil {
				t.Fatal(err)
			}
			want, err := fileStore.Query(context.Background(), tc.filter)
			if err != nil {
				t.Fatal(err)
			}
			a, _ := json.Marshal(got.Rows)
			b, _ := json.Marshal(want.Rows)
			if got.Total != want.Total || string(a) != string(b) {
				t.Fatalf("query mismatch: mysql_total=%d file_total=%d rows_equal=%t", got.Total, want.Total, string(a) == string(b))
			}
		})
	}
}

func mysqlFixtureDB(t *testing.T, records []Record) *sql.DB {
	t.Helper()
	// Opt-in: the JSON file contains {"dsn":"..."} and never appears in logs.
	path := os.Getenv("NPS_ACCESSLOG_MYSQL_FIXTURE_CONFIG")
	if path == "" {
		t.Skip("set NPS_ACCESSLOG_MYSQL_FIXTURE_CONFIG for read-only MySQL fixture verification")
	}
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal("cannot read fixture connection config")
	}
	var cfgFile struct{ DSN string }
	if strings.HasSuffix(path, ".env") {
		for _, line := range strings.Split(string(b), "\n") {
			key, value, ok := strings.Cut(line, "=")
			if ok && strings.TrimSpace(key) == "NPS_MYSQL_DSN" {
				cfgFile.DSN = strings.Trim(strings.TrimSpace(value), "'\"")
			}
		}
	} else if err = json.Unmarshal(b, &cfgFile); err != nil {
		t.Fatal("invalid fixture connection config")
	}
	if cfgFile.DSN == "" {
		t.Fatal("missing fixture DSN")
	}
	cfg, err := mysql.ParseDSN(cfgFile.DSN)
	if err != nil {
		t.Fatal("invalid fixture DSN")
	}
	cfg.ParseTime = true
	cfg.InterpolateParams = true
	cfg.Timeout = 5 * time.Second
	cfg.ReadTimeout = 10 * time.Second
	connector, err := mysql.NewConnector(cfg)
	if err != nil {
		t.Fatal("cannot initialize fixture connector")
	}
	selects := []string{}
	for _, r := range records {
		payload, _ := json.Marshal(r)
		selects = append(selects, fmt.Sprintf("SELECT '%s' AS id,'%s' AS source_ip,%d AS client_id,%d AS tunnel_id,%d AS host_id,'%s' AS kind,CAST('%s' AS DATETIME(6)) AS started_at,%d AS status_code,'%s' AS state,CONVERT(0x%s USING utf8mb4) AS payload", r.ID, r.SourceIP, r.ClientID, r.TunnelID, r.HostID, r.Kind, r.StartedAt.Format("2006-01-02 15:04:05.000000"), r.StatusCode, r.State, hex.EncodeToString(payload)))
	}
	db := sql.OpenDB(fixtureConnector{Connector: connector, fixture: strings.Join(selects, " UNION ALL ")})
	t.Cleanup(func() { db.Close() })
	return db
}
