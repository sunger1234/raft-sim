# raft-sim

A deterministic, single-threaded network simulator for Raft. One seeded event
loop drives tricked-up timers, message delays, drops, and partitions, so any
cluster failure reproduces exactly from its seed and scenario.

## Why

Raft bugs hide in interleavings: a delayed `RequestVote` reply, a leader
partitioned just after it appends, a follower that keeps a conflicting tail.
Real networks replay those interleavings by luck. `raft-sim` makes them
explicit and repeatable in milliseconds.

## Fault model

- Messages are delivered in send order per tick but may arrive out of order
  across ticks because each send draws a delay from `[MinDelay, MaxDelay]`.
- `DropRate` drops a message independently at send time.
- `NetworkConfig.Partitioned(from, to)` is consulted at send time and can cut
  links in one direction, both directions, or any scripted pattern.
- Partitions affect message delivery only. Nodes never crash and timers never
  stop: an isolated leader keeps counting heartbeats until it is healed.

## Safety and liveness assumptions

Safety (at most one leader per term, committed entries never change):

- Nodes are single-threaded and never lose stable storage; terms, votes, and
  logs survive every step.
- A candidate wins with votes from a strict majority of *all* nodes in the
  cluster, including partitioned ones.
- A leader only advances `commitIndex` for an entry from its current term
  replicated on a majority. Entries from earlier terms commit transitively
  once the new leader's no-op commits.
- Followers truncate their log from the first entry whose term disagrees with
  `AppendEntries`.

Liveness (a leader is eventually elected and commits new entries) holds only
while a majority of nodes can exchange messages, and only after the network
stabilizes long enough for an election timeout plus one heartbeat:

- Election timeouts are drawn uniformly from
  `[ElectionTimeout, ElectionTimeout+ElectionJitter)`.
- Leaders send heartbeats every `HeartbeatTicks`.
- Election timing relies on the simulator's virtual clock, not wall time.

Known limits: no snapshots, no membership changes, no client sessions, and no
disk faults. A crashed node is modeled as an isolated one.

## Install

Requires Go 1.22 or newer.

```sh
go test ./...
go run ./cmd/raft-sim -seed 7
```

Flags for the demo scenario: `-seed`, `-nodes`, `-drop`, `-ticks`, and
`-partition-leader` (default true). The command exits non-zero if the
scenario's invariants fail.

## Usage as a library

```go
cfg := sim.ClusterConfig{
	Nodes:           5,
	Seed:            1,
	Network:         sim.NetworkConfig{Seed: 1, MinDelay: 1, MaxDelay: 3},
	ElectionTimeout: 10,
	ElectionJitter:  10,
	HeartbeatTicks:  3,
}
faults := sim.NewFaults(5)
cfg.Network.Partitioned = faults.Partitioned

c := sim.NewCluster(cfg)
c.Run(200, func(c *sim.Cluster) bool {
	l := c.Leader()
	return l != nil && l.CommitIndex() > 0
})
leader := c.Leader()
leader.Propose("set x=1")
faults.Isolate(leader.ID)
c.Run(300, func(c *sim.Cluster) bool {
	l := c.Leader()
	return l != nil && l.ID != leader.ID && l.CommitIndex() > 0
})
```

## Layout

- `sim/network.go` - virtual wire: seeded delays, drops, delivery queue.
- `sim/node.go` - Raft node: elections, log replication, commit rule.
- `sim/cluster.go` - wires nodes to one network and advances lockstep ticks.
- `sim/faults.go` - directed link-fault helper implementing `Partitioned`.
- `sim/network_test.go`, `sim/node_test.go`, `sim/faults_test.go` - scenario
  tests for elections, replication, partitions, and asymmetric cuts.
- `cmd/raft-sim/main.go` - runnable leader-failover scenario.

## License

MIT, 2026, Nils Berg. See `LICENSE`.
