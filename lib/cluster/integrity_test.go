package cluster

import (
	"errors"
	"reflect"
	"sync"
	"testing"
)

func TestUnicodeUniqueFieldAliasesCannotBypassReservations(t *testing.T) {
	for _, tc := range []struct{ kind, first, second string }{
		{"tasks", `{"Password":"same"}`, `{"Paſſword":"same"}`},
		{"clients", `{"WebUserName":"same"}`, `{"WebUſerName":"same"}`},
		{"clients", `{"VerifyKey":"same"}`, `{"VerifyKey":"same"}`},
	} {
		t.Run(tc.kind+tc.second, func(t *testing.T) {
			s := testStore(t, "a")
			reset(t, s)
			mustApply(t, s, Change{Kind: tc.kind, ID: 1, Node: "a", Data: raw(tc.first)})
			before := count(t, s)
			_, err := s.Apply(Change{Kind: tc.kind, ID: 2, Node: "b", Data: raw(tc.second)})
			if !errors.Is(err, ErrDuplicate) {
				t.Errorf("Unicode alias bypassed unique field: %v", err)
			}
			if after := count(t, s); !reflect.DeepEqual(before, after) {
				t.Error("duplicate alias changed config")
			}
			reset(t, s)
			err = s.Import([]Record{{Kind: tc.kind, ID: 1, Node: "a", Data: raw(tc.first)}, {Kind: tc.kind, ID: 2, Node: "b", Data: raw(tc.second)}})
			if !errors.Is(err, ErrDuplicate) {
				t.Fatalf("Unicode alias bypassed import uniqueness: %v", err)
			}
			if after := count(t, s); after.Revision != 0 || len(after.Records) != 0 {
				t.Fatal("duplicate import partially committed")
			}
		})
	}
}

func TestDuplicateProtectedFieldAliasesAreRejected(t *testing.T) {
	for _, tc := range []struct{ kind, data string }{
		{"tasks", `{"Password":"first","Paſſword":"second"}`},
		{"tasks", `{"Paſſword":"second","Password":"first"}`},
		{"tasks", `{"Password":"first","Password":"second"}`},
		{"clients", `{"WebUserName":"first","WebUſerName":"second"}`},
		{"clients", `{"VerifyKey":"first","VerifyKey":"second"}`},
		{"hosts", `{"Client":{"Id":1,"Id":2}}`},
	} {
		if _, err := validate(Change{Kind: tc.kind, ID: 1, Node: "a", Data: raw(tc.data)}); err == nil {
			t.Errorf("ambiguous protected fields accepted: %s", tc.data)
		}
	}
}

func TestClientDeletionPreservesExistingReferences(t *testing.T) {
	for _, kind := range []string{"tasks", "hosts"} {
		t.Run(kind, func(t *testing.T) {
			a := testStore(t, "a")
			reset(t, a)
			b := testStore(t, "b")
			client := mustApply(t, a, Change{Kind: "clients", ID: 1, Node: "a", Data: raw(`{}`)})
			dependency := mustApply(t, b, Change{Kind: kind, ID: 1, Node: "b", Data: raw(`{"Client":{"Id":1}}`)})
			before := count(t, a)
			deletion := Change{Kind: "clients", ID: 1, Node: "a", Expected: client.Version, Delete: true}
			if _, err := a.Apply(deletion); err == nil {
				t.Fatal("client deletion left an existing live reference")
			}
			if after := count(t, a); !reflect.DeepEqual(before, after) {
				t.Fatal("rejected deletion changed config")
			}
			if _, err := a.ApplyBatch([]Change{deletion, {Kind: kind, ID: 1, Node: "b", Expected: dependency.Version, Delete: true}}); err != nil {
				t.Fatalf("deleting client and all dependencies should succeed: %v", err)
			}
			if after := count(t, a); len(after.Records) != 0 {
				t.Fatal("deleted dependency remains live")
			}
		})
	}
}

func TestClientDeletionUsesFinalBatchReferences(t *testing.T) {
	s := testStore(t, "a")
	reset(t, s)
	client := mustApply(t, s, Change{Kind: "clients", ID: 1, Node: "a", Data: raw(`{}`)})
	mustApply(t, s, Change{Kind: "clients", ID: 2, Node: "b", Data: raw(`{}`)})
	task := mustApply(t, s, Change{Kind: "tasks", ID: 1, Node: "a", Data: raw(`{"Client":{"Id":1}}`)})
	host := mustApply(t, s, Change{Kind: "hosts", ID: 1, Node: "b", Data: raw(`{"Client":{"Id":1}}`)})
	deletion := Change{Kind: "clients", ID: 1, Node: "a", Expected: client.Version, Delete: true}
	before := count(t, s)
	if _, err := s.ApplyBatch([]Change{deletion, {Kind: "tasks", ID: 1, Node: "a", Expected: task.Version, Delete: true}}); err == nil {
		t.Fatal("client deletion ignored remaining host reference")
	}
	if after := count(t, s); !reflect.DeepEqual(before, after) {
		t.Fatal("partially removed dependencies committed")
	}
	if _, err := s.ApplyBatch([]Change{deletion,
		{Kind: "tasks", ID: 1, Node: "a", Expected: task.Version, Data: raw(`{"Client":{"Id":2}}`)},
		{Kind: "hosts", ID: 1, Node: "b", Expected: host.Version, Data: raw(`{"Client":{"Id":-1}}`)},
	}); err != nil {
		t.Fatalf("batch final references are valid: %v", err)
	}
}

func TestResetFlowCommandUsesOwnerClaimAndFinishProtection(t *testing.T) {
	a := testStore(t, "a")
	reset(t, a)
	b := testStore(t, "b")
	before := count(t, a)
	for _, kind := range []string{"clients", "tasks", "hosts", "global"} {
		id := 1
		if kind == "global" {
			id = 0
		}
		if _, err := a.Enqueue("b", "reset_flow", kind, id, nil); err != nil {
			t.Fatalf("reset_flow %s rejected: %v", kind, err)
		}
	}
	if commands, err := a.ClaimCommands(10); err != nil || len(commands) != 0 {
		t.Fatalf("wrong node claimed reset: %v %+v", err, commands)
	}
	commands, err := b.ClaimCommands(10)
	if err != nil || len(commands) != 4 {
		t.Fatalf("owner failed to claim resets: %v %+v", err, commands)
	}
	for _, command := range commands {
		if command.Action != "reset_flow" || command.Node != "b" || command.State != "running" {
			t.Fatalf("invalid claimed reset: %+v", command)
		}
		if err := a.FinishCommand(command.ID, ""); !errors.Is(err, ErrConflict) {
			t.Fatalf("non-owner finished reset: %v", err)
		}
		if err := b.FinishCommand(command.ID, ""); err != nil {
			t.Fatal(err)
		}
	}
	for _, tc := range []struct {
		kind string
		id   int
	}{{"global", 1}, {"clients", 0}, {"tasks", -1}, {"unknown", 1}} {
		if _, err := a.Enqueue("b", "reset_flow", tc.kind, tc.id, nil); err == nil {
			t.Fatalf("invalid reset target accepted: %+v", tc)
		}
	}
	if after := count(t, a); !reflect.DeepEqual(before, after) {
		t.Fatal("reset command changed config")
	}
}

func TestConcurrentCASAndUniqueReservations(t *testing.T) {
	a := testStore(t, "a")
	reset(t, a)
	b := testStore(t, "b")
	r := mustApply(t, a, Change{Kind: "clients", ID: 1, Node: "a", Data: raw(`{}`)})
	for _, unique := range []bool{false, true} {
		start := make(chan struct{})
		errs := make(chan error, 2)
		var wg sync.WaitGroup
		for i, s := range []*Store{a, b} {
			wg.Add(1)
			go func(i int, s *Store) {
				defer wg.Done()
				<-start
				c := Change{Kind: "clients", ID: 1, Node: s.Node, Expected: r.Version, Data: raw(`{}`)}
				if unique {
					c = Change{Kind: "tasks", ID: i + 1, Node: s.Node, Data: raw(`{"Paſſword":"same"}`)}
				}
				_, err := s.Apply(c)
				errs <- err
			}(i, s)
		}
		close(start)
		wg.Wait()
		close(errs)
		passed, rejected := 0, 0
		want := ErrConflict
		if unique {
			want = ErrDuplicate
		}
		for err := range errs {
			if err == nil {
				passed++
			} else if errors.Is(err, want) {
				rejected++
			} else {
				t.Fatal(err)
			}
		}
		if passed != 1 || rejected != 1 {
			t.Fatalf("concurrent unique=%t: successes=%d rejected=%d", unique, passed, rejected)
		}
	}
}
