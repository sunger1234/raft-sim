package sim

import (
	"reflect"
	"testing"
)

func TestFaultsDirectedLinks(t *testing.T) {
	f := NewFaults(3)
	if !f.LinkUp(0, 1) || !f.LinkUp(1, 0) || f.Partitioned(0, 2) {
		t.Fatal("new fault set must have every link up")
	}

	f.Cut(0, 1)
	if f.LinkUp(0, 1) || !f.Partitioned(0, 1) {
		t.Fatal("Cut(0, 1) must drop 0 -> 1")
	}
	if !f.LinkUp(1, 0) {
		t.Fatal("Cut(0, 1) must leave the reverse direction up")
	}

	f.CutBoth(0, 2)
	if f.LinkUp(0, 2) || f.LinkUp(2, 0) {
		t.Fatal("CutBoth must drop both directions")
	}
	if !f.LinkUp(1, 2) {
		t.Fatal("unrelated link 1 <-> 2 must stay up")
	}

	f.Heal()
	for from := range 3 {
		for to := range 3 {
			if from != to && !f.LinkUp(from, to) {
				t.Fatalf("Heal left %d -> %d down", from, to)
			}
		}
	}

	f.Isolate(1)
	for j := range 3 {
		if j == 1 {
			continue
		}
		if f.LinkUp(1, j) || f.LinkUp(j, 1) {
			t.Fatalf("Isolate(1) left a link with %d up", j)
		}
	}
	if !f.LinkUp(0, 2) {
		t.Fatal("Isolate(1) must not touch 0 <-> 2")
	}

	f.Heal()
	f.Split(2)
	for from := range 3 {
		for to := range 3 {
			if from == to {
				continue
			}
			cross := (from < 2) != (to < 2)
			if cross && f.LinkUp(from, to) {
				t.Fatalf("cross-group link %d -> %d must be down", from, to)
			}
			if !cross && !f.LinkUp(from, to) {
				t.Fatalf("in-group link %d -> %d must stay up", from, to)
			}
		}
	}

	// Out-of-range and self operations are no-ops, not panics.
	f.Cut(-1, 0)
	f.Cut(0, 5)
	f.Cut(1, 1)
	f.Isolate(9)
}

func TestAsymmetricReplyCutStallsCommitThenHeals(t *testing.T) {
	cfg := scenarioConfig(4)
	faults := NewFaults(cfg.Nodes)
	cfg.Network.Partitioned = faults.Partitioned
	c := NewCluster(cfg)
	if !c.Run(200, hasCommittedLeader) {
		t.Fatal("no stable leader within 200 ticks")
	}
	leader := c.Leader()
	if _, ok := leader.Propose("before cut"); !ok {
		t.Fatal("Propose rejected before cut")
	}
	idx := leader.LastLogIndex()
	if !c.Run(200, func(c *Cluster) bool {
		for _, n := range c.Nodes {
			if n.CommitIndex() < idx {
				return false
			}
		}
		return true
	}) {
		t.Fatal("pre-cut entry did not commit on every node")
	}

	// Requests from the leader still reach followers; only the replies are
	// cut, so the leader cannot learn that a quorum stored its entry.
	term := leader.Term()
	for _, p := range leader.peers {
		faults.Cut(p, leader.ID)
	}
	if _, ok := leader.Propose("during cut"); !ok {
		t.Fatal("Propose rejected on leader with cut replies")
	}
	cutIdx := leader.LastLogIndex()
	c.Run(120, func(*Cluster) bool { return false })
	if leader.Role() != Leader || leader.Term() != term {
		t.Fatalf("leader changed under reply cut: role=%s term=%d", leader.Role(), leader.Term())
	}
	if leader.CommitIndex() >= cutIdx {
		t.Fatalf("leader committed index %d without receiving replies", cutIdx)
	}
	for _, n := range c.Nodes {
		if n.ID != leader.ID && n.LastLogIndex() < cutIdx {
			t.Fatalf("follower %d never stored the cut-period entry", n.ID)
		}
	}

	faults.Heal()
	if !c.Run(200, func(c *Cluster) bool {
		for _, n := range c.Nodes {
			if n.CommitIndex() < cutIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatal("entry did not commit after healing the reply path")
	}
	want := []string{"before cut", "during cut"}
	for _, n := range c.Nodes {
		if got := committedData(n); !reflect.DeepEqual(got, want) {
			t.Fatalf("node %d committed %v, want %v", n.ID, got, want)
		}
	}
}

func TestGroupPartitionElectsLeaderInMajority(t *testing.T) {
	cfg := scenarioConfig(5)
	faults := NewFaults(cfg.Nodes)
	cfg.Network.Partitioned = faults.Partitioned
	c := NewCluster(cfg)
	if !c.Run(200, hasCommittedLeader) {
		t.Fatal("no stable leader within 200 ticks")
	}
	old := c.Leader()
	oldTerm := old.Term()
	if _, ok := old.Propose("shared entry"); !ok {
		t.Fatal("Propose rejected before partition")
	}
	sharedIdx := old.LastLogIndex()
	if !c.Run(200, func(c *Cluster) bool {
		for _, n := range c.Nodes {
			if n.CommitIndex() < sharedIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatal("shared entry did not commit before partition")
	}

	minority := []int{old.ID}
	var majority []int
	for _, n := range c.Nodes {
		if n.ID != old.ID {
			majority = append(majority, n.ID)
		}
	}
	faults.Partition(minority, majority)

	if !c.Run(300, func(c *Cluster) bool {
		l := c.Leader()
		return l != nil && l.ID != old.ID && l.Term() > oldTerm && l.CommitIndex() > 0
	}) {
		t.Fatal("majority group did not elect a higher-term leader")
	}
	newLeader := c.Leader()
	if old.Role() != Leader || old.Term() != oldTerm {
		t.Fatalf("minority leader changed during partition: role=%s term=%d", old.Role(), old.Term())
	}
	if _, ok := newLeader.Propose("majority entry"); !ok {
		t.Fatal("new leader rejected proposal")
	}
	freshIdx := newLeader.LastLogIndex()
	if !c.Run(200, func(c *Cluster) bool {
		for _, id := range majority {
			if c.Nodes[id].CommitIndex() < freshIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatal("majority entry did not commit in the majority group")
	}

	faults.Heal()
	if !c.Run(400, hasCommittedLeader) {
		t.Fatal("cluster did not converge within 400 ticks after heal")
	}
	if old.Role() != Follower || old.Term() != c.Leader().Term() {
		t.Fatalf("minority leader after heal: role=%s term=%d, want follower in term %d",
			old.Role(), old.Term(), c.Leader().Term())
	}
	want := []string{"shared entry", "majority entry"}
	for _, n := range c.Nodes {
		if got := committedData(n); !reflect.DeepEqual(got, want) {
			t.Fatalf("node %d committed %v, want %v", n.ID, got, want)
		}
	}
}
