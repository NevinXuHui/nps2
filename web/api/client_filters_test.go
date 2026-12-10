package api

import (
	"testing"

	webservice "github.com/djylb/nps/web/service"
)

func TestClientListRejectsInvalidFilters(t *testing.T) {
	for _, values := range []map[string]string{{"connection": "invalid"}, {"status": "invalid"}, {"filter_client_id": "bad"}, {"filter_client_id": "0"}, {"filter_client_id": "-2"}} {
		c := &liveContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: values}}}
		(&App{}).ListClients(c)
		if c.status != 400 {
			t.Fatalf("status: %d", c.status)
		}
	}
}

type filterClientService struct {
	webservice.ClientService
	t *testing.T
}

func (s filterClientService) List(in webservice.ListClientsInput) webservice.ListClientsResult {
	if in.Connection != "offline" || in.Status != "enabled" || in.Visibility.IsAdmin || len(in.Visibility.ClientIDs) != 1 || in.Visibility.ClientIDs[0] != 3 {
		s.t.Fatalf("input: %+v", in)
	}
	return webservice.ListClientsResult{}
}

func TestClientListForwardsFiltersWithVisibility(t *testing.T) {
	c := &clientSpeedContext{rateResponseContext: rateResponseContext{rateInputContext: rateInputContext{values: map[string]string{"connection": "offline", "status": "enabled"}}}}
	a := &App{Services: webservice.Services{Clients: filterClientService{t: t}, Authz: webservice.DefaultAuthorizationService{}}}
	a.ListClients(c)
}
