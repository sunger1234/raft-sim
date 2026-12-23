package sim

import (
	"reflect"
	"testing"
)

func scenarioConfig(seed int64) ClusterConfig {
	return ClusterConfig{
		Nodes:           5,
		Seed:            seed,
		Network:         NetworkConfig{Seed: seed, MinDelay: 1, MaxDelay: 3},
		ElectionTimeout: 10,
		ElectionJitter:  10,
		HeartbeatTicks:  3,
	}
}

func hasCommittedLeader(c *Cluster) bool {
	l := c.Leader()
	if l == nil || l.CommitIndex() == 0 {
		return false
	}
	for _, n := range c.Nodes {
		if n.Term() != l.Term() || n.LeaderID() != l.ID {
			return false
		}
	}
	return true
}

func committedData(n *Node) []string {
	var out []string
	for _, e := range n.Committed() {
		if e.Data != "" {
			out = append(out, e.Data)
		}
	}
	return out
}

func TestElectsSingleLeaderAndCommitsNoop(t *testing.T) {
	c := NewCluster(scenarioConfig(1))
	if !c.Run(200, hasCommittedLeader) {
		t.Fatal("no stable leader within 200 ticks")
	}
	leader := c.Leader()
	leaders := 0
	for _, n := range c.Nodes {
		if n.Role() == Leader {
			leaders++
			if n.ID != leader.ID {
				t.Fatalf("second leader %d in term %d", n.ID, n.Term())
			}
		}
		if n.Term() != leader.Term() {
			t.Fatalf("node %d term = %d, leader term = %d", n.ID, n.Term(), leader.Term())
		}
		if n.LeaderID() != leader.ID {
			t.Fatalf("node %d leader = %d, want %d", n.ID, n.LeaderID(), leader.ID)
		}
	}
	if leaders != 1 {
		t.Fatalf("leaders = %d, want 1", leaders)
	}
}

func TestProposalsReplicateToAllNodes(t *testing.T) {
	c := NewCluster(scenarioConfig(2))
	if !c.Run(200, hasCommittedLeader) {
		t.Fatal("no stable leader within 200 ticks")
	}
	leader := c.Leader()
	commands := []string{"put a=1", "put b=2", "put c=3"}
	for _, cmd := range commands {
		if _, ok := leader.Propose(cmd); !ok {
			t.Fatalf("Propose(%q) rejected by leader", cmd)
		}
	}
	last := leader.LastLogIndex()
	committed := c.Run(200, func(c *Cluster) bool {
		for _, n := range c.Nodes {
			if n.CommitIndex() < last {
				return false
			}
		}
		return true
	})
	if !committed {
		t.Fatal("entries did not commit on every node within 200 ticks")
	}
	for _, n := range c.Nodes {
		if got := committedData(n); !reflect.DeepEqual(got, commands) {
			t.Fatalf("node %d committed %v, want %v", n.ID, got, commands)
		}
		if got := n.Log(); !reflect.DeepEqual(got, leader.Log()) {
			t.Fatalf("node %d log differs from leader log", n.ID)
		}
	}
}

func TestIsolatedLeaderStaleEntryIsTruncatedOnHeal(t *testing.T) {
	cfg := scenarioConfig(3)
	isolated := -1
	cfg.Network.Partitioned = func(from, to int) bool {
		return from == isolated || to == isolated
	}
	c := NewCluster(cfg)
	if !c.Run(200, hasCommittedLeader) {
		t.Fatal("no stable leader within 200 ticks")
	}
	old := c.Leader()
	oldTerm := old.Term()
	if _, ok := old.Propose("before cut"); !ok {
		t.Fatal("Propose rejected before cut")
	}
	beforeIdx := old.LastLogIndex()
	if !c.Run(200, func(c *Cluster) bool {
		for _, n := range c.Nodes {
			if n.CommitIndex() < beforeIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatal("pre-cut entry did not commit")
	}

	isolated = old.ID
	if _, ok := old.Propose("stale entry"); !ok {
		t.Fatal("Propose rejected on isolated leader")
	}

	newLeaderReady := c.Run(300, func(c *Cluster) bool {
		l := c.Leader()
		return l != nil && l.ID != old.ID && l.Term() > oldTerm && l.CommitIndex() > 0
	})
	if !newLeaderReady {
		t.Fatal("majority did not elect a higher-term leader within 300 ticks")
	}
	newLeader := c.Leader()
	if _, ok := newLeader.Propose("fresh entry"); !ok {
		t.Fatal("Propose rejected on new leader")
	}
	freshIdx := newLeader.LastLogIndex()
	if !c.Run(200, func(c *Cluster) bool {
		for _, n := range c.Nodes {
			if n.ID == old.ID {
				continue
			}
			if n.CommitIndex() < freshIdx {
				return false
			}
		}
		return true
	}) {
		t.Fatal("fresh entry did not commit in majority")
	}

	if old.CommitIndex() >= old.LastLogIndex() {
		t.Fatalf("isolated leader committed its stale entry: commit=%d last=%d",
			old.CommitIndex(), old.LastLogIndex())
	}

	isolated = -1
	if !c.Run(400, hasCommittedLeader) {
		t.Fatal("cluster did not converge within 400 ticks after heal")
	}
	if old.Role() != Follower || old.Term() != c.Leader().Term() {
		t.Fatalf("old leader after heal: role=%s term=%d, want follower in term %d",
			old.Role(), old.Term(), c.Leader().Term())
	}
	want := []string{"before cut", "fresh entry"}
	for _, n := range c.Nodes {
		if got := committedData(n); !reflect.DeepEqual(got, want) {
			t.Fatalf("node %d committed %v, want %v", n.ID, got, want)
		}
	}
}
