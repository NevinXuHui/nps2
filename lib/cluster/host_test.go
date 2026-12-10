package cluster

import (
	"encoding/json"
	"errors"
	"sync"
	"testing"
)

func hostChange(id int, node, host, location, scheme string) Change {
	data, _ := json.Marshal(map[string]any{"Id": id, "Host": host, "Location": location, "Scheme": scheme, "Client": map[string]int{"Id": -1}})
	return Change{Kind: "hosts", ID: id, Node: node, Data: data}
}

func TestHostRoutesRespectOwnerLocationAndSymmetricSchemeOverlap(t *testing.T) {
	store := testStore(t, "manager")
	for _, tc := range []struct {
		name, firstNode, secondNode, firstHost, secondHost, firstLocation, secondLocation, firstScheme, secondScheme string
		conflict                                                                                                     bool
	}{
		{"same route", "a", "a", "route.example", "route.example", "/", "/", "http", "http", true},
		{"all before http", "a", "a", "route.example", "route.example", "/", "/", "all", "http", true},
		{"all after http", "a", "a", "route.example", "route.example", "/", "/", "http", "all", true},
		{"all before https", "a", "a", "route.example", "route.example", "/", "/", "all", "https", true},
		{"all after https", "a", "a", "route.example", "route.example", "/", "/", "https", "all", true},
		{"empty defaults", "a", "a", "route.example", "route.example", "", "/", "", "https", true},
		{"invalid scheme defaults", "a", "a", "route.example", "route.example", "/", "/", "invalid", "http", true},
		{"http https coexist", "a", "a", "route.example", "route.example", "/", "/", "http", "https", false},
		{"different owner", "a", "b", "route.example", "route.example", "/", "/", "all", "all", false},
		{"different location", "a", "a", "route.example", "route.example", "/a", "/b", "all", "all", false},
		{"different host", "a", "a", "one.example", "two.example", "/", "/", "all", "all", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reset(t, store)
			mustApply(t, store, hostChange(1, tc.firstNode, tc.firstHost, tc.firstLocation, tc.firstScheme))
			_, err := store.Apply(hostChange(2, tc.secondNode, tc.secondHost, tc.secondLocation, tc.secondScheme))
			if tc.conflict && !errors.Is(err, ErrDuplicate) {
				t.Fatalf("expected route conflict, got %v", err)
			}
			if !tc.conflict && err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestHostRouteBatchChecksFinalStateAndRollsBackConflicts(t *testing.T) {
	store := testStore(t, "a")
	reset(t, store)
	a := mustApply(t, store, hostChange(1, "a", "route.example", "/a", "all"))
	b := mustApply(t, store, hostChange(2, "a", "route.example", "/b", "all"))
	left, right := hostChange(1, "a", "route.example", "/b", "all"), hostChange(2, "a", "route.example", "/a", "all")
	left.Expected = a.Version
	right.Expected = b.Version
	updated, err := store.ApplyBatch([]Change{left, right})
	if err != nil {
		t.Fatal("valid route swap rejected:", err)
	}
	before := count(t, store)
	collision := hostChange(2, "a", "route.example", "/b", "https")
	collision.Expected = updated[1].Version
	if _, err := store.Apply(collision); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected conflict, got %v", err)
	}
	after := count(t, store)
	if before.Revision != after.Revision || string(before.Records[1].Data) != string(after.Records[1].Data) {
		t.Fatal("route conflict changed committed configuration")
	}
	// Add-before-delete may overlap in the intermediate transaction state but is valid at commit.
	replacement := hostChange(3, "a", "route.example", "/b", "all")
	if _, err := store.ApplyBatch([]Change{replacement, {Kind: "hosts", ID: 1, Node: "a", Expected: updated[0].Version, Delete: true}}); err != nil {
		t.Fatal("valid atomic replacement rejected:", err)
	}
}

func TestHostRouteImportIsAtomicAndAllowsDifferentOwners(t *testing.T) {
	store := testStore(t, "a")
	reset(t, store)
	convert := func(c Change) Record { return Record{Kind: c.Kind, ID: c.ID, Node: c.Node, Data: c.Data} }
	records := []Record{convert(hostChange(1, "a", "route.example", "", "http")), convert(hostChange(2, "a", "route.example", "/", "all"))}
	if err := store.Import(records); !errors.Is(err, ErrDuplicate) {
		t.Fatalf("expected atomic import conflict, got %v", err)
	}
	if snapshot := count(t, store); len(snapshot.Records) != 0 || snapshot.Revision != 0 {
		t.Fatal("conflicting route import was partially committed")
	}
	records[1].Node = "b"
	if err := store.Import(records); err != nil {
		t.Fatal("different owners cannot import the same host:", err)
	}
}

func TestConcurrentHostRouteCreationHasOneWinner(t *testing.T) {
	a, b := testStore(t, "manager-a"), testStore(t, "manager-b")
	reset(t, a)
	start := make(chan struct{})
	results := make(chan error, 2)
	var wg sync.WaitGroup
	for i, store := range []*Store{a, b} {
		wg.Add(1)
		go func(id int, s *Store) {
			defer wg.Done()
			<-start
			_, err := s.Apply(hostChange(id, "owner", "route.example", "/", "all"))
			results <- err
		}(i+1, store)
	}
	close(start)
	wg.Wait()
	close(results)
	winners, conflicts := 0, 0
	for err := range results {
		if err == nil {
			winners++
		} else if errors.Is(err, ErrDuplicate) {
			conflicts++
		} else {
			t.Fatal(err)
		}
	}
	if winners != 1 || conflicts != 1 {
		t.Fatalf("route race winners=%d conflicts=%d", winners, conflicts)
	}
}
