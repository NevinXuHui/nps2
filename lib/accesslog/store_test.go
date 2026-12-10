package accesslog

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

func testStore(t *testing.T) *Store {
	t.Helper()
	s, err := Open(t.TempDir(), nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	SetDefault(s)
	t.Cleanup(func() { SetDefault(nil); s.Close() })
	return s
}

func TestSessionConcurrentCountersAndRecovery(t *testing.T) {
	root := t.TempDir()
	s, err := Open(root, nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	SetDefault(s)
	defer SetDefault(nil)
	a := Start(Record{Kind: "connection", ClientID: 1, Source: "[::1]:1234"})
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 100 {
				a.Add(2, 3)
			}
		}()
	}
	wg.Wait()
	a.Finish(errors.New("backend refused"))
	a.Finish(nil)
	_ = Start(Record{Kind: "connection", ClientID: 2, Source: "127.0.0.1:9"})
	s.Close()
	s, err = Open(root, nil, 30)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Close()
	res, err := s.Query(context.Background(), Filter{ClientID: 1, State: "error", SourceIP: "::1"})
	if err != nil || res.Total != 1 {
		t.Fatalf("query: %+v %v", res, err)
	}
	r := res.Rows[0]
	if r.BytesIn != 1600 || r.BytesOut != 2400 || r.EndedAt == nil || r.Error != "backend refused" {
		t.Fatalf("incorrect final counters: %+v", r)
	}
	res, err = s.Query(context.Background(), Filter{State: "interrupted"})
	if err != nil || res.Total != 1 || res.Rows[0].ClientID != 2 {
		t.Fatalf("recovery: %+v %v", res, err)
	}
	res, err = s.Query(context.Background(), Filter{Limit: 1, Offset: 1})
	if err != nil || res.Total != 2 || len(res.Rows) != 1 {
		t.Fatalf("pagination: %+v %v", res, err)
	}
}

func TestHTTPRequestMetadataAndPrivacy(t *testing.T) {
	s := testStore(t)
	req := httptest.NewRequest("POST", "http://example.test/a%20b?token=secret", strings.NewReader("private body"))
	req.RemoteAddr = "192.0.2.10:1234"
	req.Header.Set("Cookie", "session=secret")
	req.Header.Set("Authorization", "Bearer secret")
	rec := httptest.NewRecorder()
	w, r, finish := HTTP(rec, req, Record{ClientID: 7})
	if _, ok := w.(http.Flusher); !ok {
		t.Fatal("Flusher support lost")
	}
	if _, ok := w.(http.Hijacker); ok {
		t.Fatal("invented Hijacker support")
	}
	io.Copy(io.Discard, r.Body)
	w.WriteHeader(201)
	w.Write([]byte("reply"))
	finish()
	res, err := s.Query(context.Background(), Filter{Kind: "http", StatusCode: 201})
	if err != nil || res.Total != 1 {
		t.Fatalf("query: %+v %v", res, err)
	}
	got := res.Rows[0]
	if got.Method != "POST" || got.Domain != "example.test" || got.Path != "/a%20b" || got.BytesIn != 12 || got.BytesOut != 5 {
		t.Fatalf("metadata: %+v", got)
	}
	if strings.Contains(got.Path, "secret") {
		t.Fatal("query string leaked")
	}
}

func TestDisabledAndRetentionValidation(t *testing.T) {
	SetDefault(nil)
	if Start(Record{}) != nil {
		t.Fatal("disabled recorder created session")
	}
	var s *Store
	r, err := s.Query(context.Background(), Filter{})
	if err != nil || r.Enabled || len(r.Rows) != 0 {
		t.Fatalf("disabled query: %+v %v", r, err)
	}
	if _, err = Open(t.TempDir(), nil, 0); err == nil {
		t.Fatal("accepted invalid retention")
	}
}

func TestClientSetFilterPaginationAndIntersection(t *testing.T) {
	s := testStore(t)
	for _, id := range []int{1, 2, 3, 2} {
		Start(Record{ClientID: id}).Finish(nil)
	}
	for _, tc := range []struct {
		name         string
		filter       Filter
		total, count int
	}{
		{"unrestricted", Filter{}, 4, 4},
		{"set pagination", Filter{ClientIDs: []int{2, 3}, Limit: 1, Offset: 1}, 3, 1},
		{"intersection", Filter{ClientIDs: []int{2, 3}, ClientID: 2}, 2, 2},
		{"conflicting", Filter{ClientIDs: []int{2, 3}, ClientID: 1}, 0, 0},
		{"empty set", Filter{ClientIDs: []int{}}, 0, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := s.Query(context.Background(), tc.filter)
			if err != nil || got.Total != tc.total || len(got.Rows) != tc.count {
				t.Fatalf("query total=%d rows=%d err=%v", got.Total, len(got.Rows), err)
			}
			for _, r := range got.Rows {
				if tc.filter.ClientIDs != nil && r.ClientID != 2 && r.ClientID != 3 {
					t.Fatalf("unexpected client %d", r.ClientID)
				}
			}
		})
	}
}
func TestSQLClientSetFilter(t *testing.T) {
	where, args := sqlFilter(Filter{ClientIDs: []int{2, 3}, ClientID: 2})
	if !strings.Contains(where, "client_id IN (?,?)") || !strings.Contains(where, "client_id=?") || len(args) != 3 {
		t.Fatalf("intersection where=%s args=%v", where, args)
	}
	where, args = sqlFilter(Filter{ClientIDs: []int{}})
	if !strings.Contains(where, "1=0") || len(args) != 0 {
		t.Fatalf("empty set where=%s args=%v", where, args)
	}
	where, args = sqlFilter(Filter{})
	if strings.Contains(where, " IN ") || strings.Contains(where, "1=0") || len(args) != 0 {
		t.Fatalf("unrestricted where=%s args=%v", where, args)
	}
}
