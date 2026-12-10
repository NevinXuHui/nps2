package cluster

import "testing"

func TestPayloadIdentityRequiresAnInteger(t *testing.T) {
	for _, payload := range []string{`{"Id":null}`, `{"Id":"0"}`, `{"Id":0.5}`, `{"Id":0,"id":0}`, `null`, `[]`} {
		if _, e := validate(Change{Kind: "global", ID: 0, Node: "a", Data: raw(payload)}); e == nil {
			t.Fatalf("invalid identity accepted: %s", payload)
		}
	}
}
