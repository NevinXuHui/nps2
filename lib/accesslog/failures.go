package accesslog

import (
	"context"
	"database/sql"
	"sort"
	"strings"
	"time"
)

type FailureRow struct {
	SourceIP      string    `json:"source_ip"`
	ClientID      int       `json:"client_id"`
	TunnelID      int       `json:"tunnel_id"`
	HostID        int       `json:"host_id"`
	Kind          string    `json:"kind"`
	FailureReason string    `json:"failure_reason"`
	Count         int       `json:"count"`
	FirstAt       time.Time `json:"first_at"`
	LastAt        time.Time `json:"last_at"`
}

type FailureResult struct {
	Rows          []FailureRow `json:"rows"`
	Total         int          `json:"total"`
	Enabled       bool         `json:"enabled"`
	Backend       string       `json:"backend"`
	RecordTotal   int          `json:"record_total"`
	RetainedScope string       `json:"retained_scope"`
}

// failureRules is shared by the in-memory classifier and SQL CASE expression.
// Alternatives are ORed; every fragment within an alternative must match.
var failureRules = []struct {
	reason       string
	alternatives [][]string
}{
	{"client_offline", [][]string{{"client is offline"}, {"client ", " is not connect"}}},
	{"source_denied", [][]string{{"source access denied"}, {"source ip", "denied"}, {"source denied"}}},
	{"destination_denied", [][]string{{"destination access denied"}, {"destination denied"}}},
	{"access_denied", [][]string{{"proxy access denied"}}},
	{"connection_limit", [][]string{{"connection limit"}, {"connection cap"}, {"too many connections"}, {"max connections"}}},
	{"target_refused", [][]string{{"connection refused"}, {"refused the connection"}, {"backend refused"}}},
	{"timeout", [][]string{{"timeout"}, {"timed out"}, {"deadline exceeded"}}},
	{"connection_reset", [][]string{{"connection reset"}, {"broken pipe"}}},
}

// FailureReason derives a presentation value without changing persisted state.
// In-progress errors are provisional and excluded until the session finishes.
func FailureReason(r Record) string {
	state := strings.ToLower(r.State)
	if state == "active" {
		return ""
	}
	if r.Error == "" && state != "error" && state != "interrupted" && state != "rejected" && state != "denied" {
		return ""
	}
	message := strings.ToLower(r.Error)
	for _, rule := range failureRules {
		for _, alternative := range rule.alternatives {
			matched := true
			for _, fragment := range alternative {
				matched = matched && strings.Contains(message, fragment)
			}
			if matched {
				return rule.reason
			}
		}
	}
	return "other"
}

func failureReasonSQL() string {
	message := "LOWER(COALESCE(JSON_UNQUOTE(JSON_EXTRACT(payload,'$.error')),''))"
	parts := []string{"CASE WHEN LOWER(state)='active' THEN '' WHEN " + message + "='' AND LOWER(state) NOT IN ('error','interrupted','rejected','denied') THEN ''"}
	for _, rule := range failureRules {
		alternatives := make([]string, 0, len(rule.alternatives))
		for _, alternative := range rule.alternatives {
			fragments := make([]string, 0, len(alternative))
			for _, fragment := range alternative {
				fragments = append(fragments, "LOCATE('"+fragment+"',"+message+")>0")
			}
			alternatives = append(alternatives, "("+strings.Join(fragments, " AND ")+")")
		}
		parts = append(parts, "WHEN "+strings.Join(alternatives, " OR ")+" THEN '"+rule.reason+"'")
	}
	return strings.Join(parts, " ") + " ELSE 'other' END"
}

func (s *Store) FailureSummary(ctx context.Context, f Filter) (FailureResult, error) {
	res := FailureResult{Rows: []FailureRow{}, Enabled: s != nil, Backend: "file", RetainedScope: "file: all retained JSONL records within retention"}
	if s == nil {
		return res, nil
	}
	if f.Limit <= 0 || f.Limit > 200 {
		f.Limit = 50
	}
	if f.Offset < 0 {
		f.Offset = 0
	}
	if s.db != nil {
		res.Backend = "mysql"
		res.RetainedScope = "mysql: currently retained records"
		return s.failureSummarySQL(ctx, f, res)
	}
	all, err := s.retainedRecords(ctx)
	if err != nil {
		return res, err
	}
	type key struct {
		source               string
		client, tunnel, host int
		kind, reason         string
	}
	groups := make(map[key]FailureRow)
	cutoff := time.Now().Add(-s.retention)
	for _, r := range all {
		if err := ctx.Err(); err != nil {
			return res, err
		}
		reason := FailureReason(r)
		if reason == "" || r.StartedAt.Before(cutoff) || !matches(r, f) {
			continue
		}
		k := key{r.SourceIP, r.ClientID, r.TunnelID, r.HostID, r.Kind, reason}
		row := groups[k]
		if row.Count == 0 {
			row = FailureRow{SourceIP: r.SourceIP, ClientID: r.ClientID, TunnelID: r.TunnelID, HostID: r.HostID, Kind: r.Kind, FailureReason: reason, FirstAt: r.StartedAt, LastAt: r.StartedAt}
		}
		row.Count++
		if r.StartedAt.Before(row.FirstAt) {
			row.FirstAt = r.StartedAt
		}
		if r.StartedAt.After(row.LastAt) {
			row.LastAt = r.StartedAt
		}
		groups[k] = row
		res.RecordTotal++
	}
	for _, r := range groups {
		res.Rows = append(res.Rows, r)
	}
	sort.Slice(res.Rows, func(i, j int) bool {
		a, b := res.Rows[i], res.Rows[j]
		if !a.LastAt.Equal(b.LastAt) {
			return a.LastAt.After(b.LastAt)
		}
		if a.SourceIP != b.SourceIP {
			return a.SourceIP < b.SourceIP
		}
		if a.ClientID != b.ClientID {
			return a.ClientID < b.ClientID
		}
		if a.TunnelID != b.TunnelID {
			return a.TunnelID < b.TunnelID
		}
		if a.HostID != b.HostID {
			return a.HostID < b.HostID
		}
		if a.Kind != b.Kind {
			return a.Kind < b.Kind
		}
		return a.FailureReason < b.FailureReason
	})
	res.Total = len(res.Rows)
	start := min(f.Offset, len(res.Rows))
	res.Rows = res.Rows[start:min(start+f.Limit, len(res.Rows))]
	return res, nil
}

func (s *Store) failureSummarySQL(ctx context.Context, f Filter, res FailureResult) (FailureResult, error) {
	where, args := sqlFilter(f)
	// Group in MySQL; only two scalar totals and the requested group page reach Go.
	// Binary string grouping matches Go regardless of the database collation.
	classified := "SELECT CAST(source_ip AS BINARY) AS source_ip,client_id,tunnel_id,host_id,CAST(kind AS BINARY) AS kind,started_at," + failureReasonSQL() + " AS failure_reason FROM nps_access_logs WHERE " + where
	grouped := "SELECT source_ip,client_id,tunnel_id,host_id,kind,failure_reason,COUNT(*) AS failure_count,MIN(started_at) AS first_at,MAX(started_at) AS last_at FROM (" + classified + ") AS classified WHERE failure_reason<>'' GROUP BY source_ip,client_id,tunnel_id,host_id,kind,failure_reason"
	// Keep totals and the page on one read snapshot while concurrent logs arrive.
	tx, err := s.db.BeginTx(ctx, &sql.TxOptions{Isolation: sql.LevelRepeatableRead, ReadOnly: true})
	if err != nil {
		return res, err
	}
	defer tx.Rollback()
	if err = tx.QueryRowContext(ctx, "SELECT COUNT(*),COALESCE(SUM(failure_count),0) FROM ("+grouped+") AS grouped", args...).Scan(&res.Total, &res.RecordTotal); err != nil {
		return res, err
	}
	params := append(append([]any{}, args...), f.Limit, f.Offset)
	rows, err := tx.QueryContext(ctx, grouped+" ORDER BY last_at DESC,source_ip,client_id,tunnel_id,host_id,kind,failure_reason LIMIT ? OFFSET ?", params...)
	if err != nil {
		return res, err
	}
	for rows.Next() {
		var row FailureRow
		if err = rows.Scan(&row.SourceIP, &row.ClientID, &row.TunnelID, &row.HostID, &row.Kind, &row.FailureReason, &row.Count, &row.FirstAt, &row.LastAt); err != nil {
			rows.Close()
			return res, err
		}
		res.Rows = append(res.Rows, row)
	}
	err = rows.Err()
	rows.Close()
	if err != nil {
		return res, err
	}
	return res, tx.Commit()
}
