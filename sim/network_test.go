package sim

import (
	"reflect"
	"testing"
)

func TestNetworkFixedDelayPreservesOrder(t *testing.T) {
	n := NewNetwork(NetworkConfig{Seed: 1, MinDelay: 2, MaxDelay: 2})
	for i := range 5 {
		n.Send(Message{From: 0, To: 1, Term: i})
	}
	if got := n.Advance(); len(got) != 0 {
		t.Fatalf("delivered %d messages after 1 tick, want 0", len(got))
	}
	got := n.Advance()
	if len(got) != 5 {
		t.Fatalf("delivered %d messages after 2 ticks, want 5", len(got))
	}
	for i, m := range got {
		if m.Term != i {
			t.Fatalf("delivery order = %v, want terms 0..4", terms(got))
		}
	}
}

func TestNetworkDropsOnlyCutDirection(t *testing.T) {
	n := NewNetwork(NetworkConfig{
		Seed:     1,
		MinDelay: 1,
		MaxDelay: 1,
		Partitioned: func(from, to int) bool {
			return from == 0
		},
	})
	n.Send(Message{From: 0, To: 1, Term: 1})
	n.Send(Message{From: 1, To: 0, Term: 2})
	got := n.Advance()
	if len(got) != 1 || got[0].Term != 2 {
		t.Fatalf("delivered %v, want only the 1 -> 0 message", terms(got))
	}
	delivered, dropped := n.Stats()
	if delivered != 1 || dropped != 1 {
		t.Fatalf("stats = (%d delivered, %d dropped), want (1, 1)", delivered, dropped)
	}
	if n.InFlight() != 0 {
		t.Fatalf("in flight = %d, want 0", n.InFlight())
	}
}

func TestNetworkReplaysIdenticallyFromSeed(t *testing.T) {
	run := func(seed int64) []int {
		n := NewNetwork(NetworkConfig{Seed: seed, MinDelay: 1, MaxDelay: 4, DropRate: 0.3})
		for i := range 20 {
			n.Send(Message{From: i % 3, To: (i + 1) % 3, Term: i})
		}
		var out []int
		for range 10 {
			for _, m := range n.Advance() {
				out = append(out, m.Term)
			}
		}
		return out
	}
	a, b := run(9), run(9)
	if !reflect.DeepEqual(a, b) {
		t.Fatalf("same seed produced different deliveries: %v vs %v", a, b)
	}
	if len(a) == 0 {
		t.Fatal("delivered nothing; drop rate likely broken")
	}
}

func terms(msgs []Message) []int {
	out := make([]int, len(msgs))
	for i, m := range msgs {
		out[i] = m.Term
	}
	return out
}
