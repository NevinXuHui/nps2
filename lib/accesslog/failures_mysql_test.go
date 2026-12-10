package accesslog

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"encoding/json"
	"fmt"
	"strings"
	"testing"
	"time"

	"github.com/go-sql-driver/mysql"
)

// fixtureConnector executes the production SQL against SELECT-only inline
// records. No reference to a real nps_access_logs table reaches the server.
type fixtureConnector struct {
	driver.Connector
	fixture string
}

func (c fixtureConnector) Connect(ctx context.Context) (driver.Conn, error) {
	conn, err := c.Connector.Connect(ctx)
	if err != nil {
		return nil, err
	}
	return fixtureConn{Conn: conn, fixture: c.fixture}, nil
}

type fixtureConn struct {
	driver.Conn
	fixture string
}

func (c fixtureConn) Prepare(string) (driver.Stmt, error) {
	return nil, fmt.Errorf("fixture rejects prepare fallback")
}
func (c fixtureConn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("fixture requires explicit read-only transaction")
}
func (c fixtureConn) ExecContext(context.Context, string, []driver.NamedValue) (driver.Result, error) {
	return nil, fmt.Errorf("fixture rejects exec")
}
func (c fixtureConn) BeginTx(ctx context.Context, opts driver.TxOptions) (driver.Tx, error) {
	if !opts.ReadOnly {
		return nil, fmt.Errorf("fixture requires a read-only transaction")
	}
	return c.Conn.(driver.ConnBeginTx).BeginTx(ctx, opts)
}
func (c fixtureConn) QueryContext(ctx context.Context, query string, args []driver.NamedValue) (driver.Rows, error) {
	if !strings.HasPrefix(query, "SELECT ") || !strings.Contains(query, "FROM nps_access_logs WHERE ") {
		return nil, fmt.Errorf("fixture rejects non-fixture query")
	}
	query = strings.ReplaceAll(query, "FROM nps_access_logs WHERE ", "FROM ("+c.fixture+") AS fixture WHERE ")
	if strings.Contains(query, "nps_access_logs") {
		return nil, fmt.Errorf("fixture rejects production table reference")
	}
	return c.Conn.(driver.QueryerContext).QueryContext(ctx, query, args)
}

func TestFailureSummaryMySQLReadOnlyInlineFixture(t *testing.T) {
	base := time.Now().UTC().Truncate(time.Second).Add(-time.Hour)
	records := []Record{}
	for i := 0; i < 251; i++ {
		records = append(records, Record{ID: fmt.Sprint(i), State: "error", Error: "the client 42 is not connect", SourceIP: "192.0.2.1", Kind: "connection", ClientID: 42, TunnelID: 7, StartedAt: base.Add(time.Duration(i) * time.Second)})
	}
	for i, message := range []string{"source access denied: proxy access denied", "destination access denied: proxy access denied", "proxy access denied", "dial tcp: connection refused", "i/o timeout", "connection reset by peer", "byterate: too many connections", "unknown failure", "tímeout"} {
		records = append(records, Record{ID: fmt.Sprint(300 + i), State: "error", Error: message, SourceIP: "192.0.2.2", Kind: "http", ClientID: 43, HostID: 9, StartedAt: base.Add(time.Duration(300+i) * time.Second), StatusCode: 502, Path: "/find"})
	}
	records = append(records, Record{ID: "success", State: "closed", StartedAt: base}, Record{ID: "active", State: "active", Error: "client is offline", StartedAt: base})
	db := mysqlFixtureDB(t, records)
	s := &Store{db: db}
	fileStore := testStore(t)
	for _, r := range records {
		fileStore.save(r)
		if r.State == "active" {
			fileStore.active[r.ID] = &Session{record: r, store: fileStore}
		}
	}
	for _, tc := range []struct {
		name   string
		filter Filter
	}{
		{"uppercase kind", Filter{Kind: "HTTP"}},
		{"uppercase state", Filter{State: "ERROR"}},
		{"missing field separators", Filter{Search: "    the client"}},
		{"kind trailing space", Filter{Kind: "http "}},
		{"state trailing space", Filter{State: "error "}},
		{"all", Filter{Limit: 200}},
		{"group page", Filter{Limit: 1, Offset: 1}},
		{"outside page", Filter{Offset: 99}},
		{"client intersection and time", Filter{ClientIDs: []int{42, 43}, ClientID: 42, TunnelID: 7, Kind: "connection", SourceIP: "192.0.2.1", State: "error", From: base.Add(time.Second), Until: base.Add(2 * time.Second)}},
		{"search status host", Filter{Search: "FIND", StatusCode: 502, HostID: 9}},
		{"empty remark match set", Filter{ClientIDs: []int{}}},
		{"conflicting client", Filter{ClientIDs: []int{43}, ClientID: 42}},
		{"success", Filter{State: "closed"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.FailureSummary(context.Background(), tc.filter)
			if err != nil {
				t.Fatal(err)
			}
			want, err := fileStore.FailureSummary(context.Background(), tc.filter)
			if err != nil {
				t.Fatal(err)
			}
			a, _ := json.Marshal(got.Rows)
			b, _ := json.Marshal(want.Rows)
			if got.Total != want.Total || got.RecordTotal != want.RecordTotal || string(a) != string(b) {
				t.Fatalf("mysql/file mismatch: mysql_groups=%d file_groups=%d mysql_records=%d file_records=%d rows_equal=%t", got.Total, want.Total, got.RecordTotal, want.RecordTotal, string(a) == string(b))
			}
			if got.Backend != "mysql" || got.RetainedScope == "" {
				t.Fatalf("metadata: %+v", got)
			}
		})
	}
}

// skippedFixtureConn simulates the MySQL driver's parameterized-query fallback.
type skippedFixtureConn struct{ queries, prepares int }

func (c *skippedFixtureConn) Prepare(string) (driver.Stmt, error) {
	c.prepares++
	return nil, fmt.Errorf("unexpected underlying prepare")
}
func (*skippedFixtureConn) Close() error { return nil }
func (*skippedFixtureConn) Begin() (driver.Tx, error) {
	return nil, fmt.Errorf("unexpected underlying begin")
}
func (c *skippedFixtureConn) QueryContext(context.Context, string, []driver.NamedValue) (driver.Rows, error) {
	c.queries++
	return nil, driver.ErrSkip
}

type fixedFixtureConnector struct{ conn driver.Conn }

func (c fixedFixtureConnector) Connect(context.Context) (driver.Conn, error) { return c.conn, nil }
func (fixedFixtureConnector) Driver() driver.Driver                          { return &mysql.MySQLDriver{} }

func TestMySQLInlineFixtureRejectsFallbackAndNonReadOperations(t *testing.T) {
	raw := &skippedFixtureConn{}
	conn := fixtureConn{Conn: raw, fixture: "SELECT 1"}
	db := sql.OpenDB(fixedFixtureConnector{conn: conn})
	defer db.Close()
	if _, err := db.QueryContext(context.Background(), "SELECT payload FROM nps_access_logs WHERE client_id=?", 42); err == nil {
		t.Fatal("accepted driver fallback")
	}
	if raw.queries != 1 || raw.prepares != 0 {
		t.Fatalf("fallback escaped wrapper: queries=%d prepares=%d", raw.queries, raw.prepares)
	}
	for _, query := range []string{"SELECT payload FROM nps_access_logs", "DELETE FROM nps_access_logs WHERE 1=1", "SELECT 1"} {
		if _, err := conn.QueryContext(context.Background(), query, nil); err == nil {
			t.Fatal("accepted non-fixture query")
		}
	}
	if _, err := conn.ExecContext(context.Background(), "DELETE FROM nps_access_logs", nil); err == nil {
		t.Fatal("accepted exec")
	}
	if _, err := conn.Begin(); err == nil {
		t.Fatal("accepted implicit transaction")
	}
	if _, err := conn.BeginTx(context.Background(), driver.TxOptions{}); err == nil {
		t.Fatal("accepted writable transaction")
	}
	if _, err := conn.Prepare("SELECT * FROM nps_access_logs"); err == nil {
		t.Fatal("accepted prepare")
	}
	if raw.queries != 1 || raw.prepares != 0 {
		t.Fatal("rejected operation reached underlying connection")
	}
}
