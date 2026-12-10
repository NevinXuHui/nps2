package service

import (
	"testing"

	"github.com/djylb/nps/lib/file"
	"github.com/djylb/nps/lib/servercfg"
)

func TestClientFiltersBeforePagination(t *testing.T) {
	rows := []*file.Client{
		{Id: 1, IsConnect: true, Status: true},
		{Id: 2, IsConnect: false, Status: true},
		{Id: 3, IsConnect: true, Status: false},
		{Id: 4, IsConnect: false, Status: false},
		{Id: 5, IsConnect: true, Status: true},
	}
	for _, tc := range []struct {
		name, connection, status string
		offset, limit, total     int
		ids                      []int
	}{
		{"online page", "online", "", 1, 1, 3, []int{3}},
		{"offline", "offline", "", 0, 0, 2, []int{2, 4}},
		{"enabled", "", "enabled", 0, 0, 3, []int{1, 2, 5}},
		{"disabled", "", "disabled", 0, 0, 2, []int{3, 4}},
		{"combined", "online", "enabled", 1, 10, 2, []int{5}},
		{"beyond last page", "offline", "disabled", 3, 10, 1, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service := DefaultClientService{
				ConfigProvider: func() *servercfg.Snapshot { return &servercfg.Snapshot{} },
				Backend: Backend{Repository: stubRepository{listVisibleClient: func(in ListClientsInput) ([]*file.Client, int) {
					if in.Offset != 0 || in.Limit != 0 {
						t.Fatal("repository paginated before filtering")
					}
					if in.Search != "demo" || in.Sort != "Id" || in.Order != "desc" || len(in.Visibility.ClientIDs) != 2 || in.Visibility.IsAdmin {
						t.Fatal("query or visibility lost")
					}
					return rows, len(rows)
				}}},
			}
			result := service.List(ListClientsInput{Offset: tc.offset, Limit: tc.limit, Search: "demo", Sort: "Id", Order: "desc", Connection: tc.connection, Status: tc.status, Visibility: ClientVisibility{ClientIDs: []int{1, 2}}})
			if result.Total != tc.total || len(result.Rows) != len(tc.ids) {
				t.Fatalf("result: %+v", result)
			}
			for i, id := range tc.ids {
				if result.Rows[i].Id != id {
					t.Fatalf("row %d: %d", i, result.Rows[i].Id)
				}
			}
		})
	}
}

func TestClientIDAndAddressFilters(t *testing.T) {
	s := DefaultClientService{
		ConfigProvider: func() *servercfg.Snapshot { return &servercfg.Snapshot{} },
		Backend: Backend{Repository: stubRepository{listVisibleClient: func(ListClientsInput) ([]*file.Client, int) {
			return []*file.Client{{Id: 1, Addr: "172.105.149.160:1234", LocalAddr: "10.1.1.2"}, {Id: 2, Addr: "192.0.2.1", LocalAddr: "10.1.1.3"}}, 2
		}}},
	}
	for _, tc := range []struct {
		input ListClientsInput
		want  int
	}{
		{ListClientsInput{ClientID: 2}, 2},
		{ListClientsInput{Address: "172.105."}, 1},
		{ListClientsInput{Address: "10.1.1.3"}, 2},
		{ListClientsInput{ClientID: 2, Address: "172.105."}, 0},
	} {
		got := s.List(tc.input)
		if tc.want == 0 {
			if got.Total != 0 {
				t.Fatalf("unexpected match: %+v", got)
			}
			continue
		}
		if got.Total != 1 || len(got.Rows) != 1 || got.Rows[0].Id != tc.want {
			t.Fatalf("result: %+v", got)
		}
	}
}
