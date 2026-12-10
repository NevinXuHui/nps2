package cluster

import (
	"errors"
	"fmt"
	"reflect"
	"strings"
	"sync"
	"testing"
)

func TestClientCredentialNamespace(t *testing.T) {
	for _, fields := range [][2]string{{"RegisterKey", "RegisterKey"}, {"RegisterKey", "VerifyKey"}, {"VerifyKey", "RegisterKey"}, {"VerifyKey", "VerifyKey"}} {
		t.Run(fields[0]+"/"+fields[1], func(t *testing.T) {
			s := testStore(t, "a")
			reset(t, s)
			first := raw(fmt.Sprintf(`{"%s":"private-credential"}`, fields[0]))
			second := raw(fmt.Sprintf(`{"%s":"private-credential"}`, fields[1]))
			mustApply(t, s, Change{Kind: "clients", ID: 1, Node: "a", Data: first})
			before := count(t, s)
			_, err := s.Apply(Change{Kind: "clients", ID: 2, Node: "b", Data: second})
			if !errors.Is(err, ErrDuplicate) || strings.Contains(err.Error(), "private-credential") {
				t.Fatalf("cross-client credential accepted or leaked: %v", err)
			}
			if after := count(t, s); !reflect.DeepEqual(before, after) {
				t.Fatal("rejected credential create changed config")
			}
			other := mustApply(t, s, Change{Kind: "clients", ID: 2, Node: "b", Data: raw(`{}`)})
			before = count(t, s)
			if _, err = s.Apply(Change{Kind: "clients", ID: 2, Node: "b", Expected: other.Version, Data: second}); !errors.Is(err, ErrDuplicate) {
				t.Fatalf("credential update accepted: %v", err)
			}
			if after := count(t, s); !reflect.DeepEqual(before, after) {
				t.Fatal("rejected credential update changed config")
			}
			reset(t, s)
			if _, err = s.ApplyBatch([]Change{{Kind: "clients", ID: 1, Node: "a", Data: first}, {Kind: "clients", ID: 2, Node: "b", Data: second}}); !errors.Is(err, ErrDuplicate) {
				t.Fatalf("credential batch accepted: %v", err)
			}
			if after := count(t, s); after.Revision != 0 || len(after.Records) != 0 {
				t.Fatal("duplicate credential batch partially committed")
			}
			if err = s.Import([]Record{{Kind: "clients", ID: 1, Node: "a", Data: first}, {Kind: "clients", ID: 2, Node: "b", Data: second}}); !errors.Is(err, ErrDuplicate) {
				t.Fatalf("credential import accepted: %v", err)
			}
			if after := count(t, s); after.Revision != 0 || len(after.Records) != 0 {
				t.Fatal("duplicate credential import partially committed")
			}
		})
	}
}

func TestRegisterKeyAliases(t *testing.T) {
	for _, alias := range []string{"registerkey", "REGISTERKEY", "RegiſterKey", "RegisterKey"} {
		t.Run(alias, func(t *testing.T) {
			s := testStore(t, "a")
			reset(t, s)
			mustApply(t, s, Change{Kind: "clients", ID: 1, Node: "a", Data: raw(fmt.Sprintf(`{"%s":"credential"}`, alias))})
			if _, err := s.Apply(Change{Kind: "clients", ID: 2, Node: "b", Data: raw(`{"VerifyKey":"credential"}`)}); !errors.Is(err, ErrDuplicate) {
				t.Fatalf("RegisterKey alias bypassed shared namespace: %v", err)
			}
			for _, data := range []string{
				fmt.Sprintf(`{"RegisterKey":"first","%s":"second"}`, alias),
				fmt.Sprintf(`{"%s":"first","RegisterKey":"second"}`, alias),
			} {
				if _, err := validate(Change{Kind: "clients", ID: 3, Node: "a", Data: raw(data)}); err == nil {
					t.Fatalf("ambiguous RegisterKey alias accepted: %s", alias)
				}
			}
		})
	}
	for _, data := range []string{`{"RegisterKey":"first","RegisterKey":"second"}`, `{"RegisterKey":null}`, `{"RegisterKey":123}`} {
		if _, err := validate(Change{Kind: "clients", ID: 1, Node: "a", Data: raw(data)}); err == nil {
			t.Errorf("invalid RegisterKey accepted: %s", data)
		}
	}
}

func TestClientCredentialOwnershipAndRelease(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	data := raw(`{"Id":7,"VerifyKey":"same-owner","RegisterKey":"same-owner"}`)
	r := mustApply(t, s, Change{Kind: "clients", ID: 7, Node: "a", Data: data})
	if !reflect.DeepEqual(r.Data, data) {
		t.Fatal("credentials were rewritten")
	}
	mustApply(t, s, Change{Kind: "clients", ID: 8, Node: "b", Data: raw(`{"VerifyKey":"","RegisterKey":""}`)})
	mustApply(t, s, Change{Kind: "clients", ID: 9, Node: "b", Data: raw(`{"VerifyKey":"","RegisterKey":""}`)})
	if _, err := s.Apply(Change{Kind: "clients", ID: 10, Node: "b", Data: raw(`{"RegisterKey":"same-owner"}`)}); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("same-owner credential was not reserved: %v", err)
	}
	r = mustApply(t, s, Change{Kind: "clients", ID: 7, Node: "a", Expected: r.Version, Data: raw(`{"VerifyKey":"replacement","RegisterKey":"replacement"}`)})
	mustApply(t, s, Change{Kind: "clients", ID: 10, Node: "b", Data: raw(`{"VerifyKey":"same-owner"}`)})
	mustApply(t, s, Change{Kind: "clients", ID: 7, Node: "a", Expected: r.Version, Delete: true})
	mustApply(t, s, Change{Kind: "clients", ID: 11, Node: "b", Data: raw(`{"RegisterKey":"replacement"}`)})
	reset(t, s)
	if err := s.Import([]Record{{Kind: "clients", ID: 7, Node: "a", Data: data}, {Kind: "clients", ID: 8, Node: "b", Data: raw(`{"VerifyKey":"different","RegisterKey":"other"}`)}}); err != nil {
		t.Fatalf("valid distinct import rejected: %v", err)
	}
}

func TestClientCredentialChecksLegacyUnreservedRegisterKey(t *testing.T) {
	for _, field := range []string{"VerifyKey", "RegisterKey"} {
		t.Run(field, func(t *testing.T) {
			s := testStore(t, "a")
			reset(t, s)
			mustApply(t, s, Change{Kind: "clients", ID: 1, Node: "a", Data: raw(`{"RegisterKey":"legacy-credential"}`)})
			// Earlier stores persisted RegisterKey without adding any reservation.
			if _, err := s.DB.Exec("DELETE FROM nps_cluster_keys WHERE kind='clients' AND object_id=1"); err != nil {
				t.Fatal(err)
			}
			before := count(t, s)
			_, err := s.Apply(Change{Kind: "clients", ID: 2, Node: "b", Data: raw(fmt.Sprintf(`{"%s":"legacy-credential"}`, field))})
			if !errors.Is(err, ErrDuplicate) {
				t.Fatalf("legacy RegisterKey ownership lost: %v", err)
			}
			if after := count(t, s); !reflect.DeepEqual(before, after) {
				t.Fatal("legacy credential collision changed config")
			}
		})
	}
}

func TestConcurrentClientCredentialNamespace(t *testing.T) {
	for _, fields := range [][2]string{{"RegisterKey", "RegisterKey"}, {"RegisterKey", "VerifyKey"}, {"VerifyKey", "RegisterKey"}, {"VerifyKey", "VerifyKey"}} {
		for _, update := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/%s/update=%t", fields[0], fields[1], update), func(t *testing.T) {
				a := testStore(t, "a")
				reset(t, a)
				b := testStore(t, "b")
				versions := [2]int64{}
				if update {
					for i, s := range []*Store{a, b} {
						versions[i] = mustApply(t, s, Change{Kind: "clients", ID: i + 1, Node: s.Node, Data: raw(`{}`)}).Version
					}
				}
				start := make(chan struct{})
				errs := make(chan error, 2)
				var wg sync.WaitGroup
				for i, s := range []*Store{a, b} {
					wg.Add(1)
					go func(i int, s *Store) {
						defer wg.Done()
						<-start
						_, err := s.Apply(Change{Kind: "clients", ID: i + 1, Node: s.Node, Expected: versions[i], Data: raw(fmt.Sprintf(`{"%s":"concurrent-credential"}`, fields[i]))})
						errs <- err
					}(i, s)
				}
				close(start)
				wg.Wait()
				close(errs)
				passed, rejected := 0, 0
				for err := range errs {
					if err == nil {
						passed++
					} else if errors.Is(err, ErrDuplicate) {
						rejected++
					} else {
						t.Fatal(err)
					}
				}
				if passed != 1 || rejected != 1 {
					t.Fatalf("credential ownership ambiguous: successes=%d duplicate=%d", passed, rejected)
				}
			})
		}
	}
}
