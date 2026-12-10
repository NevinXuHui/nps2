package accesslog

import (
	"context"
	"fmt"
	"strings"
	"testing"
	"time"
)

func TestFailureReasonLegacyAndCompletedStates(t *testing.T) {
	for _, tc := range []struct{ state, message, want string }{
		{"active", "client is offline", ""}, {"closed", "", ""},
		{"error", "the client 42 is not connect", "client_offline"},
		{"error", "the client is offline", "client_offline"},
		{"error", "proxy access denied", "access_denied"},
		{"error", "source access denied: proxy access denied", "source_denied"},
		{"error", "destination access denied: proxy access denied", "destination_denied"},
		{"rejected", "source IP denied by ACL", "source_denied"},
		{"error", "connection limit exceeded", "connection_limit"},
		{"error", "dial tcp: connection refused", "target_refused"},
		{"error", "create connection fail, the server refused the connection", "target_refused"},
		{"error", "i/o timeout", "timeout"}, {"error", "context deadline exceeded", "timeout"},
		{"error", "read tcp: connection reset by peer", "connection_reset"},
		{"interrupted", "server restarted before connection completed", "other"},
		{"error", "", "other"}, {"error", "destination denied by dest acl", "destination_denied"},
	} {
		t.Run(tc.state+"/"+tc.message, func(t *testing.T) {
			r := Record{State: tc.state, Error: tc.message}
			if got := FailureReason(r); got != tc.want {
				t.Fatalf("reason=%q want=%q", got, tc.want)
			}
			if r.State != tc.state || r.Error != tc.message {
				t.Fatal("classification changed original record")
			}
		})
	}
}

func TestFailureSummaryAllRetainedRecordsFiltersAndGroupPagination(t *testing.T) {
	s := testStore(t)
	base := time.Now().UTC().Add(-time.Hour)
	for i := 0; i < 251; i++ {
		s.save(Record{ID: fmt.Sprint(i), State: "error", Error: "the client 42 is not connect", Kind: "connection", ClientID: 42, TunnelID: 7, SourceIP: "192.0.2.1", StartedAt: base.Add(time.Duration(i) * time.Second)})
	}
	s.save(Record{ID: "other", State: "error", Error: "i/o timeout", Kind: "http", ClientID: 43, HostID: 9, SourceIP: "192.0.2.2", StartedAt: base.Add(300 * time.Second), StatusCode: 502, Path: "/find"})
	s.save(Record{ID: "success", State: "closed", Kind: "connection", ClientID: 42, StartedAt: base})
	Start(Record{Kind: "connection"}).SetError(fmt.Errorf("client is offline"))
	s.save(Record{ID: "expired", State: "error", Error: "timeout", StartedAt: base.Add(-31 * 24 * time.Hour)})
	got, err := s.FailureSummary(context.Background(), Filter{Limit: 1, Offset: 1})
	if err != nil || got.Total != 2 || got.RecordTotal != 252 || len(got.Rows) != 1 {
		t.Fatalf("all retained: %+v err=%v", got, err)
	}
	r := got.Rows[0]
	if r.Count != 251 || r.FailureReason != "client_offline" || !r.FirstAt.Equal(base) || !r.LastAt.Equal(base.Add(250*time.Second)) {
		t.Fatalf("group: %+v", r)
	}
	if got.RetainedScope == "" || !got.Enabled || got.Backend != "file" {
		t.Fatalf("metadata: %+v", got)
	}
	for _, tc := range []struct {
		name            string
		f               Filter
		groups, records int
	}{
		{"intersection", Filter{ClientIDs: []int{42, 43}, ClientID: 42, TunnelID: 7, SourceIP: "192.0.2.1", Kind: "connection", State: "error", From: base.Add(time.Second), Until: base.Add(2 * time.Second)}, 1, 2},
		{"search and status", Filter{Search: "FIND", StatusCode: 502, HostID: 9}, 1, 1},
		{"empty set", Filter{ClientIDs: []int{}}, 0, 0},
		{"conflicting set", Filter{ClientIDs: []int{43}, ClientID: 42}, 0, 0},
		{"success state", Filter{State: "closed"}, 0, 0},
		{"past last group", Filter{Offset: 99}, 2, 252},
	} {
		t.Run(tc.name, func(t *testing.T) {
			res, err := s.FailureSummary(context.Background(), tc.f)
			if err != nil || res.Total != tc.groups || res.RecordTotal != tc.records {
				t.Fatalf("summary: %+v err=%v", res, err)
			}
			if tc.f.Offset == 99 && len(res.Rows) != 0 {
				t.Fatal("out of range page was nonempty")
			}
		})
	}
	var disabled *Store
	res, err := disabled.FailureSummary(context.Background(), Filter{})
	if err != nil || res.Enabled || len(res.Rows) != 0 || res.Total != 0 || res.RecordTotal != 0 {
		t.Fatalf("disabled: %+v %v", res, err)
	}
}

func TestFailureSummaryKeepsEveryGroupingDimensionAndRetainedLimit(t *testing.T) {
	s := testStore(t)
	base := Record{State: "error", Error: "client is offline", SourceIP: "192.0.2.1", ClientID: 1, TunnelID: 2, HostID: 3, Kind: "connection", StartedAt: time.Now().UTC()}
	records := []Record{base, base, base, base, base, base, base, base}
	records[1].SourceIP = "192.0.2.2"
	records[2].ClientID = 2
	records[3].TunnelID = 3
	records[4].HostID = 4
	records[5].Kind = "http"
	records[6].Error = "i/o timeout"
	for i, r := range records {
		r.ID = fmt.Sprint(i)
		s.save(r)
	}
	res, err := s.FailureSummary(context.Background(), Filter{})
	if err != nil || res.Total != 7 || res.RecordTotal != 8 {
		t.Fatalf("group dimensions: %+v %v", res, err)
	}
	duplicates := 0
	for _, row := range res.Rows {
		if row.Count == 2 {
			duplicates++
		} else if row.Count != 1 {
			t.Fatalf("unexpected grouped count %d", row.Count)
		}
	}
	if duplicates != 1 {
		t.Fatalf("duplicate groups=%d", duplicates)
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err = s.FailureSummary(ctx, Filter{}); err != context.Canceled {
		t.Fatalf("canceled request err=%v", err)
	}
}

func TestFailureSummaryIncludesRecordsEvictedFromIndexAndRotatedFiles(t *testing.T) {
	s := testStore(t)
	base := time.Now().UTC().Add(-time.Hour)
	s.save(Record{ID: "restarted", State: "active", StartedAt: base})
	for i := 0; i < 10001; i++ {
		s.save(Record{ID: fmt.Sprintf("disk-%d", i), State: "error", Error: "client is offline", ClientID: 42, SourceIP: "192.0.2.1", Kind: "connection", StartedAt: base.Add(time.Duration(i) * time.Millisecond)})
	}
	// Finish a session in a later file; its original active/error snapshots must
	// not be counted twice and the latest completed state wins.
	s.save(Record{ID: "updated", State: "active", StartedAt: base})
	if err := s.writer.Rotate(); err != nil {
		t.Fatal(err)
	}
	s.save(Record{ID: "updated", State: "error", Error: "i/o timeout", StartedAt: base})
	res, err := s.FailureSummary(context.Background(), Filter{ClientID: 42})
	if err != nil || res.Total != 1 || res.RecordTotal != 10001 || len(res.Rows) != 1 || res.Rows[0].Count != 10001 {
		t.Fatalf("disk retained count=%d groups=%d rows=%d err=%v", res.RecordTotal, res.Total, len(res.Rows), err)
	}
	if strings.Contains(res.RetainedScope, "10000") {
		t.Fatal("summary scope still limited to index")
	}
	res, err = s.FailureSummary(context.Background(), Filter{})
	if err != nil || res.Total != 3 || res.RecordTotal != 10003 {
		t.Fatalf("deduplicated rotated summary: %+v %v", res, err)
	}
}

func TestFailureSummaryConcurrentRotationAndWrites(t *testing.T) {
	s := testStore(t)
	base := time.Now().UTC()
	done := make(chan error, 1)
	go func() {
		for i := 0; i < 1000; i++ {
			s.save(Record{ID: fmt.Sprintf("concurrent-%d", i), State: "error", Error: "i/o timeout", SourceIP: "192.0.2.1", StartedAt: base})
			if i == 500 {
				s.mu.Lock()
				err := s.writer.Rotate()
				s.mu.Unlock()
				if err != nil {
					done <- err
					return
				}
			}
		}
		done <- nil
	}()
	for i := 0; i < 5; i++ {
		res, err := s.FailureSummary(context.Background(), Filter{})
		if err != nil || res.RecordTotal > 1000 {
			t.Fatalf("concurrent summary records=%d err=%v", res.RecordTotal, err)
		}
	}
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	res, err := s.FailureSummary(context.Background(), Filter{})
	if err != nil || res.Total != 1 || res.RecordTotal != 1000 {
		t.Fatalf("final rotated count=%d groups=%d err=%v", res.RecordTotal, res.Total, err)
	}
}
