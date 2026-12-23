// Command raft-sim runs a deterministic Raft leader-failover scenario and
// prints what happened. It exits non-zero when a safety or liveness check
// fails.
package main

import (
	"flag"
	"fmt"
	"os"
	"reflect"

	"github.com/sunger1234/raft-sim/sim"
)

func main() {
	seed := flag.Int64("seed", 7, "random seed for timeouts, delays, and drops")
	nodes := flag.Int("nodes", 5, "cluster size (3 or more)")
	drop := flag.Float64("drop", 0.0, "probability that a message is dropped")
	partitionLeader := flag.Bool("partition-leader", true, "isolate the first leader and check failover")
	maxTicks := flag.Int("ticks", 600, "tick budget per phase")
	flag.Parse()

	if *nodes < 3 {
		fmt.Fprintln(os.Stderr, "raft-sim: need at least 3 nodes")
		os.Exit(2)
	}
	if *drop < 0 || *drop >= 1 {
		fmt.Fprintln(os.Stderr, "raft-sim: drop must be in [0, 1)")
		os.Exit(2)
	}

	isolated := -1
	cfg := sim.ClusterConfig{
		Nodes: *nodes,
		Seed:  *seed,
		Network: sim.NetworkConfig{
			Seed:     *seed,
			MinDelay: 1,
			MaxDelay: 3,
			DropRate: *drop,
			Partitioned: func(from, to int) bool {
				return from == isolated || to == isolated
			},
		},
		ElectionTimeout: 10,
		ElectionJitter:  10,
		HeartbeatTicks:  3,
	}
	c := sim.NewCluster(cfg)

	if !c.Run(*maxTicks, func(c *sim.Cluster) bool {
		l := c.Leader()
		return l != nil && l.CommitIndex() > 0
	}) {
		fail("no leader committed its no-op within %d ticks", *maxTicks)
	}
	leader := c.Leader()
	fmt.Printf("seed=%d nodes=%d drop=%.2f\n", *seed, *nodes, *drop)
	fmt.Printf("phase 1: elected node %d in term %d at tick %d\n", leader.ID, leader.Term(), c.Net.Now())

	commands := []string{"set x=1", "set x=2", "set y=7"}
	for _, cmd := range commands {
		if _, ok := leader.Propose(cmd); !ok {
			fail("leader %d rejected proposal %q", leader.ID, cmd)
		}
	}
	committedIdx := leader.LastLogIndex()
	if !c.Run(*maxTicks, func(c *sim.Cluster) bool {
		for _, n := range c.Nodes {
			if n.CommitIndex() < committedIdx {
				return false
			}
		}
		return true
	}) {
		fail("proposals did not commit on every node within %d ticks", *maxTicks)
	}
	fmt.Printf("phase 2: committed %d commands on all nodes by tick %d\n", len(commands), c.Net.Now())

	if *partitionLeader {
		old := leader
		oldTerm := old.Term()
		isolated = old.ID
		if _, ok := old.Propose("stale entry"); !ok {
			fail("isolated leader %d rejected proposal", old.ID)
		}
		if !c.Run(*maxTicks, func(c *sim.Cluster) bool {
			l := c.Leader()
			return l != nil && l.ID != old.ID && l.Term() > oldTerm && l.CommitIndex() > 0
		}) {
			fail("remaining majority did not elect a new leader within %d ticks", *maxTicks)
		}
		fresh := c.Leader()
		if _, ok := fresh.Propose("set x=3"); !ok {
			fail("new leader %d rejected proposal", fresh.ID)
		}
		freshIdx := fresh.LastLogIndex()
		if !c.Run(*maxTicks, func(c *sim.Cluster) bool {
			for _, n := range c.Nodes {
				if n.ID == isolated {
					continue
				}
				if n.CommitIndex() < freshIdx {
					return false
				}
			}
			return true
		}) {
			fail("new leader's proposal did not commit within %d ticks", *maxTicks)
		}
		fmt.Printf("phase 3: isolated node %d; node %d leads term %d by tick %d\n",
			old.ID, fresh.ID, fresh.Term(), c.Net.Now())

		isolated = -1
		if !c.Run(*maxTicks, func(c *sim.Cluster) bool {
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
		}) {
			fail("cluster did not converge within %d ticks after heal", *maxTicks)
		}
		if old.Role() != sim.Follower {
			fail("old leader %d still %s after heal", old.ID, old.Role())
		}
		fmt.Printf("phase 4: healed; node %d stepped down, all nodes follow node %d in term %d at tick %d\n",
			old.ID, c.Leader().ID, c.Leader().Term(), c.Net.Now())

		want := []string{"set x=1", "set x=2", "set y=7", "set x=3"}
		for _, n := range c.Nodes {
			got := committedStrings(n)
			if !reflect.DeepEqual(got, want) {
				fail("node %d committed %v, want %v", n.ID, got, want)
			}
		}
		fmt.Printf("invariant: all %d nodes share the same committed log\n", len(c.Nodes))
	}

	delivered, dropped := c.Net.Stats()
	fmt.Printf("network: delivered=%d dropped=%d\n", delivered, dropped)
}

func committedStrings(n *sim.Node) []string {
	var out []string
	for _, e := range n.Committed() {
		if e.Data != "" {
			out = append(out, e.Data)
		}
	}
	return out
}

func fail(format string, args ...any) {
	fmt.Fprintf(os.Stderr, "raft-sim: "+format+"\n", args...)
	os.Exit(1)
}
