package sim

import (
	"math/rand/v2"
	"sort"
)

// Role is the Raft state of a node.
type Role int

const (
	Follower Role = iota
	Candidate
	Leader
)

func (r Role) String() string {
	switch r {
	case Follower:
		return "follower"
	case Candidate:
		return "candidate"
	case Leader:
		return "leader"
	default:
		return "unknown"
	}
}

// LogEntry is one replicated command. Index 0 of every log is a sentinel
// entry at term 0 that is never exposed.
type LogEntry struct {
	Term int
	Data string
}

// NodeConfig holds the timing knobs for one node, measured in simulator
// ticks. Election timeouts are drawn uniformly from
// [ElectionTimeout, ElectionTimeout+ElectionJitter).
type NodeConfig struct {
	ElectionTimeout int
	ElectionJitter  int
	HeartbeatTicks  int
	Seed            int64
}

// Node is a single Raft participant. It is not safe for concurrent use; the
// Cluster drives it from one goroutine.
type Node struct {
	ID    int
	peers []int
	cfg   NodeConfig
	rng   *rand.Rand
	net   *Network

	role        Role
	currentTerm int
	votedFor    int
	leaderID    int

	log         []LogEntry
	commitIndex int

	nextIndex  map[int]int
	matchIndex map[int]int
	votes      map[int]bool

	electionTimeout  int
	electionElapsed  int
	heartbeatElapsed int
}

// NewNode creates a follower with an empty log.
func NewNode(id int, peers []int, cfg NodeConfig, net *Network) *Node {
	n := &Node{
		ID:         id,
		peers:      peers,
		cfg:        cfg,
		rng:        newRNG(cfg.Seed),
		net:        net,
		role:       Follower,
		votedFor:   -1,
		leaderID:   -1,
		log:        []LogEntry{{Term: 0}},
		nextIndex:  map[int]int{},
		matchIndex: map[int]int{},
		votes:      map[int]bool{},
	}
	n.resetElectionTimer()
	return n
}

// Role returns the node's current Raft role.
func (n *Node) Role() Role { return n.role }

// Term returns the node's current term.
func (n *Node) Term() int { return n.currentTerm }

// LeaderID returns the leader this node believes in, or -1.
func (n *Node) LeaderID() int { return n.leaderID }

// CommitIndex returns the highest log index known to be committed.
func (n *Node) CommitIndex() int { return n.commitIndex }

// LastLogIndex returns the index of the last log entry.
func (n *Node) LastLogIndex() int { return n.lastLogIndex() }

// Log returns a copy of the full log without the index-0 sentinel.
func (n *Node) Log() []LogEntry {
	out := make([]LogEntry, len(n.log)-1)
	copy(out, n.log[1:])
	return out
}

// Committed returns a copy of the committed prefix without the sentinel.
func (n *Node) Committed() []LogEntry {
	out := make([]LogEntry, n.commitIndex)
	copy(out, n.log[1:n.commitIndex+1])
	return out
}

func (n *Node) lastLogIndex() int { return len(n.log) - 1 }

func (n *Node) lastLogTerm() int { return n.log[len(n.log)-1].Term }

func (n *Node) majority() int { return (len(n.peers)+1)/2 + 1 }

func (n *Node) resetElectionTimer() {
	n.electionElapsed = 0
	n.electionTimeout = n.cfg.ElectionTimeout
	if n.cfg.ElectionJitter > 0 {
		n.electionTimeout += n.rng.IntN(n.cfg.ElectionJitter)
	}
}

func (n *Node) becomeFollower(term, leader int) {
	if term > n.currentTerm {
		n.currentTerm = term
		n.votedFor = -1
	}
	n.role = Follower
	n.leaderID = leader
	n.electionElapsed = 0
}

// Tick advances the node one simulator tick and sends whatever RPC the tick
// requires.
func (n *Node) Tick() {
	if n.role == Leader {
		n.heartbeatElapsed++
		if n.heartbeatElapsed >= n.cfg.HeartbeatTicks {
			n.heartbeatElapsed = 0
			n.broadcastAppend()
		}
		return
	}
	n.electionElapsed++
	if n.electionElapsed >= n.electionTimeout {
		n.startElection()
	}
}

// Propose appends data to the leader's log and starts replication. It returns
// the new log index, or 0 and false when this node is no longer a leader.
func (n *Node) Propose(data string) (int, bool) {
	if n.role != Leader {
		return 0, false
	}
	n.log = append(n.log, LogEntry{Term: n.currentTerm, Data: data})
	idx := n.lastLogIndex()
	n.broadcastAppend()
	return idx, true
}

// Handle processes one message addressed to this node.
func (n *Node) Handle(m Message) {
	if m.To != n.ID {
		return
	}
	// A higher term always forces a step down before dispatch.
	if m.Term > n.currentTerm {
		n.becomeFollower(m.Term, -1)
	}
	switch m.Type {
	case MsgRequestVote:
		n.handleRequestVote(m)
	case MsgRequestVoteReply:
		n.handleRequestVoteReply(m)
	case MsgAppendEntries:
		n.handleAppendEntries(m)
	case MsgAppendEntriesReply:
		n.handleAppendEntriesReply(m)
	}
}

func (n *Node) startElection() {
	n.role = Candidate
	n.currentTerm++
	n.votedFor = n.ID
	n.leaderID = -1
	n.votes = map[int]bool{n.ID: true}
	n.resetElectionTimer()
	for _, p := range n.peers {
		n.net.Send(Message{
			Type:         MsgRequestVote,
			From:         n.ID,
			To:           p,
			Term:         n.currentTerm,
			CandidateID:  n.ID,
			LastLogIndex: n.lastLogIndex(),
			LastLogTerm:  n.lastLogTerm(),
		})
	}
}

func (n *Node) handleRequestVote(m Message) {
	if m.Term != n.currentTerm {
		n.sendVoteReply(m.From, false)
		return
	}
	upToDate := m.LastLogTerm > n.lastLogTerm() ||
		(m.LastLogTerm == n.lastLogTerm() && m.LastLogIndex >= n.lastLogIndex())
	if (n.votedFor == -1 || n.votedFor == m.CandidateID) && upToDate {
		n.votedFor = m.CandidateID
		n.electionElapsed = 0
		n.sendVoteReply(m.From, true)
		return
	}
	n.sendVoteReply(m.From, false)
}

func (n *Node) sendVoteReply(to int, granted bool) {
	n.net.Send(Message{
		Type:    MsgRequestVoteReply,
		From:    n.ID,
		To:      to,
		Term:    n.currentTerm,
		Granted: granted,
	})
}

func (n *Node) handleRequestVoteReply(m Message) {
	if n.role != Candidate || m.Term != n.currentTerm {
		return
	}
	if !m.Granted {
		return
	}
	n.votes[m.From] = true
	if len(n.votes) >= n.majority() {
		n.becomeLeader()
	}
}

func (n *Node) becomeLeader() {
	n.role = Leader
	n.leaderID = n.ID
	n.heartbeatElapsed = 0
	last := n.lastLogIndex()
	for _, p := range n.peers {
		n.nextIndex[p] = last + 1
		n.matchIndex[p] = 0
	}
	// No-op entry of the new term: its commit makes earlier-term entries
	// committed transitively, as required by the Raft commit rule.
	n.log = append(n.log, LogEntry{Term: n.currentTerm})
	n.broadcastAppend()
}

func (n *Node) broadcastAppend() {
	for _, p := range n.peers {
		n.sendAppend(p)
	}
}

func (n *Node) sendAppend(peer int) {
	next := n.nextIndex[peer]
	if next < 1 {
		next = 1
	}
	prev := next - 1
	var entries []LogEntry
	if next <= n.lastLogIndex() {
		entries = append([]LogEntry(nil), n.log[next:]...)
	}
	n.net.Send(Message{
		Type:         MsgAppendEntries,
		From:         n.ID,
		To:           peer,
		Term:         n.currentTerm,
		LeaderID:     n.ID,
		PrevLogIndex: prev,
		PrevLogTerm:  n.log[prev].Term,
		Entries:      entries,
		LeaderCommit: n.commitIndex,
	})
}

func (n *Node) handleAppendEntries(m Message) {
	if m.Term < n.currentTerm {
		n.sendAppendReply(m.From, false, 0)
		return
	}
	if m.Term > n.currentTerm {
		n.becomeFollower(m.Term, -1)
	}
	n.role = Follower
	n.leaderID = m.LeaderID
	n.electionElapsed = 0

	if m.PrevLogIndex > n.lastLogIndex() || n.log[m.PrevLogIndex].Term != m.PrevLogTerm {
		hint := m.PrevLogIndex - 1
		if hint > n.lastLogIndex() {
			hint = n.lastLogIndex()
		}
		if hint < 0 {
			hint = 0
		}
		n.sendAppendReply(m.From, false, hint)
		return
	}

	// Truncate from the first entry whose term disagrees, then append the
	// leader's remaining entries. Unchecked trailing entries stay until a
	// later append conflicts with them.
	for i, e := range m.Entries {
		idx := m.PrevLogIndex + 1 + i
		if idx <= n.lastLogIndex() {
			if n.log[idx].Term != e.Term {
				n.log = append(n.log[:idx], m.Entries[i:]...)
				break
			}
			continue
		}
		n.log = append(n.log, e)
	}

	match := m.PrevLogIndex + len(m.Entries)
	if match > n.lastLogIndex() {
		match = n.lastLogIndex()
	}
	if m.LeaderCommit > n.commitIndex {
		n.commitIndex = min(m.LeaderCommit, match)
	}
	n.sendAppendReply(m.From, true, match)
}

func (n *Node) sendAppendReply(to int, success bool, match int) {
	n.net.Send(Message{
		Type:       MsgAppendEntriesReply,
		From:       n.ID,
		To:         to,
		Term:       n.currentTerm,
		Success:    success,
		MatchIndex: match,
	})
}

func (n *Node) handleAppendEntriesReply(m Message) {
	if m.Term > n.currentTerm {
		n.becomeFollower(m.Term, -1)
		return
	}
	if n.role != Leader || m.Term != n.currentTerm {
		return
	}
	if m.Success {
		if m.MatchIndex > n.matchIndex[m.From] {
			n.matchIndex[m.From] = m.MatchIndex
		}
		n.nextIndex[m.From] = n.matchIndex[m.From] + 1
		n.advanceCommit()
		return
	}
	// Fast backtrack using the follower's hint, never below index 1.
	next := m.MatchIndex + 1
	if next < 1 {
		next = 1
	}
	if next < n.nextIndex[m.From] {
		n.nextIndex[m.From] = next
		n.sendAppend(m.From)
	}
}

func (n *Node) advanceCommit() {
	matches := make([]int, 0, len(n.peers)+1)
	matches = append(matches, n.lastLogIndex())
	for _, p := range n.peers {
		matches = append(matches, n.matchIndex[p])
	}
	sort.Sort(sort.Reverse(sort.IntSlice(matches)))
	majorityMatch := matches[n.majority()-1]
	if majorityMatch > n.commitIndex && n.log[majorityMatch].Term == n.currentTerm {
		n.commitIndex = majorityMatch
	}
}
