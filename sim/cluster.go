package sim

// ClusterConfig describes one simulated cluster. Zero values are replaced by
// defaults in NewCluster.
type ClusterConfig struct {
	Nodes           int
	Seed            int64
	Network         NetworkConfig
	ElectionTimeout int
	ElectionJitter  int
	HeartbeatTicks  int
}

// Cluster wires nodes to one Network and advances everything in lockstep.
type Cluster struct {
	Net   *Network
	Nodes []*Node
}

// NewCluster creates cfg.Nodes nodes (IDs 0..Nodes-1) on a shared network.
// Each node gets an independent RNG derived from the cluster seed.
func NewCluster(cfg ClusterConfig) *Cluster {
	if cfg.Nodes < 1 {
		cfg.Nodes = 1
	}
	if cfg.ElectionTimeout <= 0 {
		cfg.ElectionTimeout = 10
	}
	if cfg.ElectionJitter < 0 {
		cfg.ElectionJitter = 0
	}
	if cfg.HeartbeatTicks <= 0 {
		cfg.HeartbeatTicks = 3
	}
	if cfg.Network.Seed == 0 {
		cfg.Network.Seed = cfg.Seed
	}
	net := NewNetwork(cfg.Network)
	c := &Cluster{Net: net}
	for i := range cfg.Nodes {
		peers := make([]int, 0, cfg.Nodes-1)
		for j := range cfg.Nodes {
			if j != i {
				peers = append(peers, j)
			}
		}
		c.Nodes = append(c.Nodes, NewNode(i, peers, NodeConfig{
			ElectionTimeout: cfg.ElectionTimeout,
			ElectionJitter:  cfg.ElectionJitter,
			HeartbeatTicks:  cfg.HeartbeatTicks,
			Seed:            cfg.Seed*100 + int64(i),
		}, net))
	}
	return c
}

// Step advances the simulation by exactly one tick: due messages are
// delivered first, then every node ticks.
func (c *Cluster) Step() {
	for _, m := range c.Net.Advance() {
		c.Nodes[m.To].Handle(m)
	}
	for _, n := range c.Nodes {
		n.Tick()
	}
}

// Run steps until cond holds or maxTicks steps have run. It reports whether
// cond held.
func (c *Cluster) Run(maxTicks int, cond func(*Cluster) bool) bool {
	for t := 0; t < maxTicks; t++ {
		if cond(c) {
			return true
		}
		c.Step()
	}
	return cond(c)
}

// Leader returns the node claiming leadership in the highest term, or nil if
// no node is a leader. During a partition two nodes may lead in different
// terms; the highest-term one wins here.
func (c *Cluster) Leader() *Node {
	var best *Node
	for _, n := range c.Nodes {
		if n.role == Leader && (best == nil || n.currentTerm > best.currentTerm) {
			best = n
		}
	}
	return best
}
