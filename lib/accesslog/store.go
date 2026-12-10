// Package accesslog records connection metadata and HTTP access records, never
// bodies, cookies, authorization headers or URL query strings.
package accesslog

import (
	"bufio"
	"context"
	"database/sql"
	"encoding/json"
	"errors"
	"net"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/djylb/nps/lib/logs"
	"github.com/google/uuid"
	"gopkg.in/natefinch/lumberjack.v2"
)

type Record struct {
	ID             string     `json:"id"`
	ParentID       string     `json:"parent_id,omitempty"`
	Kind           string     `json:"kind"`
	Protocol       string     `json:"protocol"`
	ClientID       int        `json:"client_id"`
	TunnelID       int        `json:"tunnel_id"`
	HostID         int        `json:"host_id"`
	Source         string     `json:"source"`
	SourceIP       string     `json:"source_ip"`
	Listener       string     `json:"listener"`
	Target         string     `json:"target"`
	StartedAt      time.Time  `json:"started_at"`
	EndedAt        *time.Time `json:"ended_at,omitempty"`
	DurationMS     int64      `json:"duration_ms"`
	BytesIn        int64      `json:"bytes_in"`
	BytesOut       int64      `json:"bytes_out"`
	State          string     `json:"state"`
	Error          string     `json:"error,omitempty"`
	Method         string     `json:"method,omitempty"`
	Domain         string     `json:"domain,omitempty"`
	Path           string     `json:"path,omitempty"`
	StatusCode     int        `json:"status_code,omitempty"`
	VisitorOS      string     `json:"visitor_os,omitempty"`
	VisitorBrowser string     `json:"visitor_browser,omitempty"`
}

type Filter struct {
	// ClientIDs is unrestricted when nil; an empty non-nil set matches nothing.
	ClientIDs                     []int
	ClientID, TunnelID, HostID    int
	SourceIP, Kind, State, Search string
	StatusCode                    int
	From, Until                   time.Time
	Offset, Limit                 int
}

type Result struct {
	Rows    []Record `json:"rows"`
	Total   int      `json:"total"`
	Enabled bool     `json:"enabled"`
	Backend string   `json:"backend"`
	Error   string   `json:"error,omitempty"`
}

type Store struct {
	mu        sync.Mutex
	db        *sql.DB
	writer    *lumberjack.Logger
	active    map[string]*Session
	recent    map[string]Record
	order     []string
	retention time.Duration
	stop      chan struct{}
	once      sync.Once
}

var current atomic.Pointer[Store]

// SetDefault changes only the recorder for new connections.
func SetDefault(s *Store) { current.Store(s) }
func Default() *Store     { return current.Load() }

func Open(root string, db *sql.DB, days int) (*Store, error) {
	if days < 1 {
		return nil, errors.New("access_log_retention_days must be positive")
	}
	s := &Store{db: db, active: make(map[string]*Session), recent: make(map[string]Record), retention: time.Duration(days) * 24 * time.Hour, stop: make(chan struct{})}
	if db == nil {
		dir := filepath.Join(root, "access-logs")
		if err := os.MkdirAll(dir, 0700); err != nil {
			return nil, err
		}
		files, err := filepath.Glob(filepath.Join(dir, "access*.jsonl"))
		if err != nil {
			return nil, err
		}
		sort.Slice(files, func(i, j int) bool {
			a, _ := os.Stat(files[i])
			b, _ := os.Stat(files[j])
			if a == nil || b == nil {
				return files[i] < files[j]
			}
			return a.ModTime().Before(b.ModTime())
		})
		for _, p := range files {
			if err = s.loadFile(p); err != nil {
				return nil, err
			}
		}
		// A rotated file index is bounded to the most recent 10000 records.
		for id, r := range s.recent {
			if r.State == "active" {
				r.State = "interrupted"
				r.Error = "server restarted before connection completed"
				s.recent[id] = r
			}
		}
		s.writer = &lumberjack.Logger{Filename: filepath.Join(dir, "access.jsonl"), MaxSize: 10, MaxBackups: 7, MaxAge: days}
		f, err := os.OpenFile(s.writer.Filename, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0600)
		if err != nil {
			return nil, err
		}
		f.Close()
	} else {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		// MySQL mode is a single NPS writer per database. Preserve incomplete
		// sessions as interrupted rather than inventing end times/byte counts.
		_, err := db.ExecContext(ctx, `UPDATE nps_access_logs SET state='interrupted', payload=JSON_SET(payload,'$.state','interrupted','$.error','server restarted before connection completed') WHERE state='active'`)
		if err != nil {
			return nil, err
		}
	}
	go s.cleaner()
	return s, nil
}

func (s *Store) Close() error {
	s.once.Do(func() { close(s.stop) })
	if s.writer != nil {
		return s.writer.Close()
	}
	return nil
}

func (s *Store) loadFile(path string) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	scan := bufio.NewScanner(f)
	scan.Buffer(make([]byte, 4096), 128<<10)
	for scan.Scan() {
		var r Record
		if json.Unmarshal(scan.Bytes(), &r) != nil {
			continue
		}
		if time.Since(r.StartedAt) < s.retention {
			s.remember(r)
		}
	}
	return scan.Err()
}

func (s *Store) remember(r Record) {
	if _, ok := s.recent[r.ID]; !ok {
		s.order = append(s.order, r.ID)
	}
	s.recent[r.ID] = r
	for len(s.order) > 10000 {
		delete(s.recent, s.order[0])
		s.order = s.order[1:]
	}
}

func (s *Store) save(r Record) {
	b, err := json.Marshal(r)
	if err == nil && s.db != nil {
		ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
		defer cancel()
		_, err = s.db.ExecContext(ctx, `INSERT INTO nps_access_logs(id,kind,client_id,tunnel_id,host_id,source_ip,started_at,status_code,state,payload) VALUES(?,?,?,?,?,?,?,?,?,?) ON DUPLICATE KEY UPDATE client_id=VALUES(client_id),tunnel_id=VALUES(tunnel_id),host_id=VALUES(host_id),status_code=VALUES(status_code),state=VALUES(state),payload=VALUES(payload)`, r.ID, r.Kind, r.ClientID, r.TunnelID, r.HostID, r.SourceIP, r.StartedAt.UTC(), r.StatusCode, r.State, string(b))
	} else if err == nil {
		s.mu.Lock()
		s.remember(r)
		_, err = s.writer.Write(append(b, '\n'))
		s.mu.Unlock()
	}
	if err != nil {
		logs.Warn("access log persistence failed: %v", err)
	}
}

func (s *Store) cleaner() {
	tick := time.NewTicker(time.Minute)
	defer tick.Stop()
	for {
		select {
		case <-s.stop:
			return
		case <-tick.C:
			cutoff := time.Now().Add(-s.retention)
			if s.db != nil {
				ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
				_, err := s.db.ExecContext(ctx, `DELETE FROM nps_access_logs WHERE started_at < ? AND state <> 'active' LIMIT 5000`, cutoff.UTC())
				cancel()
				if err != nil {
					logs.Warn("access log retention failed: %v", err)
				}
			}
			s.mu.Lock()
			for id, r := range s.recent {
				if r.StartedAt.Before(cutoff) {
					delete(s.recent, id)
				}
			}
			s.mu.Unlock()
		}
	}
}

func (s *Store) Query(ctx context.Context, f Filter) (Result, error) {
	res := Result{Rows: []Record{}, Enabled: s != nil, Backend: "file"}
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
		where, args := sqlFilter(f)
		if err := s.db.QueryRowContext(ctx, "SELECT COUNT(*) FROM nps_access_logs WHERE "+where, args...).Scan(&res.Total); err != nil {
			return res, err
		}
		params := append(append([]any{}, args...), f.Limit, f.Offset)
		rows, err := s.db.QueryContext(ctx, "SELECT payload FROM nps_access_logs WHERE "+where+" ORDER BY started_at DESC,id DESC LIMIT ? OFFSET ?", params...)
		if err != nil {
			return res, err
		}
		defer rows.Close()
		for rows.Next() {
			var b []byte
			var r Record
			if err = rows.Scan(&b); err != nil {
				return res, err
			}
			if err = json.Unmarshal(b, &r); err != nil {
				return res, err
			}
			s.mu.Lock()
			active := s.active[r.ID]
			s.mu.Unlock()
			if active != nil {
				r = active.Snapshot()
			}
			res.Rows = append(res.Rows, r)
		}
		return res, rows.Err()
	}
	s.mu.Lock()
	all := make(map[string]Record, len(s.recent))
	for id, r := range s.recent {
		all[id] = r
	}
	for id, a := range s.active {
		all[id] = a.Snapshot()
	}
	s.mu.Unlock()
	for _, r := range all {
		if matches(r, f) && time.Since(r.StartedAt) < s.retention {
			res.Rows = append(res.Rows, r)
		}
	}
	sort.Slice(res.Rows, func(i, j int) bool {
		if res.Rows[i].StartedAt.Equal(res.Rows[j].StartedAt) {
			return res.Rows[i].ID > res.Rows[j].ID
		}
		return res.Rows[i].StartedAt.After(res.Rows[j].StartedAt)
	})
	res.Total = len(res.Rows)
	start := min(f.Offset, len(res.Rows))
	res.Rows = res.Rows[start:min(start+f.Limit, len(res.Rows))]
	return res, nil
}

func matches(r Record, f Filter) bool {
	return (f.ClientIDs == nil || slices.Contains(f.ClientIDs, r.ClientID)) && (f.ClientID == 0 || r.ClientID == f.ClientID) && (f.TunnelID == 0 || r.TunnelID == f.TunnelID) && (f.HostID == 0 || r.HostID == f.HostID) && (f.SourceIP == "" || r.SourceIP == f.SourceIP) && (f.Kind == "" || r.Kind == f.Kind) && (f.State == "" || r.State == f.State) && (f.StatusCode == 0 || r.StatusCode == f.StatusCode) && (f.From.IsZero() || !r.StartedAt.Before(f.From)) && (f.Until.IsZero() || !r.StartedAt.After(f.Until)) && (f.Search == "" || strings.Contains(strings.ToLower(r.Target+" "+r.Domain+" "+r.Path+" "+r.Method+" "+r.Error), strings.ToLower(f.Search)))
}

func sqlFilter(f Filter) (string, []any) {
	where := []string{"1=1"}
	args := []any{}
	if f.ClientIDs != nil {
		if len(f.ClientIDs) == 0 {
			where = append(where, "1=0")
		} else {
			placeholders := make([]string, len(f.ClientIDs))
			for i, id := range f.ClientIDs {
				placeholders[i] = "?"
				args = append(args, id)
			}
			where = append(where, "client_id IN ("+strings.Join(placeholders, ",")+")")
		}
	}
	for _, v := range []struct {
		column string
		value  int
	}{{"client_id", f.ClientID}, {"tunnel_id", f.TunnelID}, {"host_id", f.HostID}, {"status_code", f.StatusCode}} {
		if v.value != 0 {
			where = append(where, v.column+"=?")
			args = append(args, v.value)
		}
	}
	for _, v := range []struct{ column, value string }{{"source_ip", f.SourceIP}, {"kind", f.Kind}, {"state", f.State}} {
		if v.value != "" {
			where = append(where, "CAST("+v.column+" AS BINARY)=CAST(? AS BINARY)")
			args = append(args, v.value)
		}
	}
	if !f.From.IsZero() {
		where = append(where, "started_at>=?")
		args = append(args, f.From.UTC())
	}
	if !f.Until.IsZero() {
		where = append(where, "started_at<=?")
		args = append(args, f.Until.UTC())
	}
	if f.Search != "" {
		// Match the same five strings and four separators as matches(), including
		// omitted optional fields. Search is literal after Unicode lowercasing.
		fields := make([]string, 0, 5)
		for _, field := range []string{"target", "domain", "path", "method", "error"} {
			fields = append(fields, "COALESCE(JSON_UNQUOTE(JSON_EXTRACT(payload,'$."+field+"')),'')")
		}
		where = append(where, "LOCATE(CAST(? AS BINARY),CAST(LOWER(CONCAT_WS(' ',"+strings.Join(fields, ",")+")) AS BINARY))>0")
		args = append(args, strings.ToLower(f.Search))
	}
	return strings.Join(where, " AND "), args
}

// Session's metadata and counters may be updated concurrently by both relay directions.
type Session struct {
	mu     sync.Mutex
	record Record
	store  *Store
	once   sync.Once
}

func Start(r Record) *Session {
	s := Default()
	if s == nil {
		return nil
	}
	r.ID = uuid.NewString()
	r.StartedAt = time.Now().UTC()
	r.State = "active"
	r.SourceIP, _, _ = net.SplitHostPort(r.Source)
	if r.SourceIP == "" {
		r.SourceIP = r.Source
	}
	r.Source = clip(r.Source, 256)
	r.Listener = clip(r.Listener, 256)
	r.Target = clip(r.Target, 2048)
	r.Path = clip(r.Path, 2048)
	r.Domain = clip(r.Domain, 256)
	r.Method = clip(r.Method, 32)
	a := &Session{record: r, store: s}
	s.mu.Lock()
	s.active[r.ID] = a
	s.mu.Unlock()
	s.save(r)
	return a
}

func clip(s string, n int) string {
	r := []rune(s)
	if len(r) > n {
		return string(r[:n])
	}
	return s
}
func (a *Session) Snapshot() Record {
	if a == nil {
		return Record{}
	}
	a.mu.Lock()
	defer a.mu.Unlock()
	r := a.record
	if r.EndedAt == nil {
		r.DurationMS = time.Since(r.StartedAt).Milliseconds()
	}
	return r
}
func (a *Session) Update(fn func(*Record)) {
	if a != nil {
		a.mu.Lock()
		fn(&a.record)
		a.mu.Unlock()
	}
}
func (a *Session) Add(in, out int64) {
	a.Update(func(r *Record) { r.BytesIn += in; r.BytesOut += out })
}
func (a *Session) SetError(err error) {
	// url.Error includes the full URL (possibly credentials/query parameters).
	var requestError *url.Error
	if errors.As(err, &requestError) {
		err = requestError.Err
	}
	if err != nil {
		a.Update(func(r *Record) {
			if r.Error == "" {
				r.Error = clip(err.Error(), 2048)
			}
		})
	}
}

// Checkpoint persists resolved routing metadata while the request is active.
func (a *Session) Checkpoint() {
	if a != nil {
		a.store.save(a.Snapshot())
	}
}
func (a *Session) Finish(err error) {
	if a == nil {
		return
	}
	a.once.Do(func() {
		a.SetError(err)
		a.Update(func(r *Record) {
			now := time.Now().UTC()
			r.EndedAt = &now
			r.DurationMS = now.Sub(r.StartedAt).Milliseconds()
			r.State = "closed"
			if r.Error != "" {
				r.State = "error"
			}
		})
		r := a.Snapshot()
		a.store.save(r)
		a.store.mu.Lock()
		delete(a.store.active, r.ID)
		a.store.mu.Unlock()
	})
}
