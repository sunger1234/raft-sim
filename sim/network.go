// Package sim implements a deterministic, single-threaded simulation of a
// Raft cluster and the network that connects it.
package sim

import (
	"math/rand/v2"
	"sort"
)

// Message is one RPC in flight between two nodes.
type Message struct {
	Type MsgType
	From int
	To   int
	Term int

	// RequestVote
	CandidateID  int
	LastLogIndex int
	LastLogTerm  int

	// RequestVoteReply
	Granted bool

	// AppendEntries
	LeaderID     int
	PrevLogIndex int
	PrevLogTerm  int
	Entries      []LogEntry
	LeaderCommit int

	// AppendEntriesReply
	Success    bool
	MatchIndex int
}

// MsgType identifies a Raft RPC.
type MsgType int

const (
	MsgRequestVote MsgType = iota
	MsgRequestVoteReply
	MsgAppendEntries
	MsgAppendEntriesReply
)

// NetworkConfig controls latency, loss, and ordering. Every random draw comes
// from one seeded source, so a run is reproducible from the seed and the
// sequence of sends.
type NetworkConfig struct {
	Seed     int64
	MinDelay int     // ticks, clamped to at least 1
	MaxDelay int     // ticks, clamped to at least MinDelay
	DropRate float64 // probability in [0, 1]

	// Partitioned is consulted at send time. A true result drops the message,
	// which lets callers cut links in one direction only.
	Partitioned func(from, to int) bool
}

type inFlight struct {
	at  int
	seq int
	msg Message
}

// Network is a virtual wire. It never delivers a message before its due tick
// and never mutates a message after Send.
type Network struct {
	cfg       NetworkConfig
	now       int
	seq       int
	rng       *rand.Rand
	queue     []inFlight
	delivered int
	dropped   int
}

// newRNG returns a PCG stream seeded from one int64, so every simulator
// component is reproducible from the cluster seed.
func newRNG(seed int64) *rand.Rand {
	return rand.New(rand.NewPCG(uint64(seed), uint64(seed)^0x9e3779b97f4a7c15))
}

// NewNetwork builds a wire with a deterministic delivery queue.
func NewNetwork(cfg NetworkConfig) *Network {
	if cfg.MinDelay < 1 {
		cfg.MinDelay = 1
	}
	if cfg.MaxDelay < cfg.MinDelay {
		cfg.MaxDelay = cfg.MinDelay
	}
	return &Network{cfg: cfg, rng: newRNG(cfg.Seed)}
}

// Now returns the current virtual tick.
func (n *Network) Now() int { return n.now }

// Send schedules msg for delivery. Delay is drawn before the drop check and
// the partition callback, so cutting a link never reshuffles later delays.
func (n *Network) Send(msg Message) {
	delay := n.cfg.MinDelay
	if n.cfg.MaxDelay > n.cfg.MinDelay {
		delay += n.rng.IntN(n.cfg.MaxDelay - n.cfg.MinDelay + 1)
	}
	drop := n.rng.Float64() < n.cfg.DropRate
	if drop || (n.cfg.Partitioned != nil && n.cfg.Partitioned(msg.From, msg.To)) {
		n.dropped++
		return
	}
	n.seq++
	n.queue = append(n.queue, inFlight{at: n.now + delay, seq: n.seq, msg: msg})
}

// Advance moves the clock forward one tick and returns every message due at
// the new tick, ordered by delivery time and then send order.
func (n *Network) Advance() []Message {
	n.now++
	sort.Slice(n.queue, func(i, j int) bool {
		if n.queue[i].at != n.queue[j].at {
			return n.queue[i].at < n.queue[j].at
		}
		return n.queue[i].seq < n.queue[j].seq
	})
	ready := make([]Message, 0)
	k := 0
	for ; k < len(n.queue) && n.queue[k].at <= n.now; k++ {
		ready = append(ready, n.queue[k].msg)
	}
	n.queue = n.queue[k:]
	n.delivered += len(ready)
	return ready
}

// InFlight reports how many messages are still queued.
func (n *Network) InFlight() int { return len(n.queue) }

// Stats returns the delivered and dropped message totals.
func (n *Network) Stats() (delivered, dropped int) {
	return n.delivered, n.dropped
}
