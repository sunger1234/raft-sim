package sim

// Faults tracks directed link failures for a cluster and doubles as a
// NetworkConfig.Partitioned callback. Every link starts up; methods mutate
// state, so a test or scenario can change faults between ticks. A link
// (from, to) that is down drops messages in that direction only, which makes
// asymmetric partitions expressible.
//
// Faults holds no timers and never drops a message already in flight: the
// network consults it when Send is called.
type Faults struct {
	n    int
	down []bool // index from*n+to
}

// NewFaults creates a fault set for n nodes with all links up.
func NewFaults(n int) *Faults {
	if n < 0 {
		n = 0
	}
	return &Faults{n: n, down: make([]bool, n*n)}
}

func (f *Faults) valid(from, to int) bool {
	return from >= 0 && from < f.n && to >= 0 && to < f.n && from != to
}

// Cut drops every message from -> to until RestoreLink or Heal.
func (f *Faults) Cut(from, to int) {
	if f.valid(from, to) {
		f.down[from*f.n+to] = true
	}
}

// CutBoth drops messages in both directions between a and b.
func (f *Faults) CutBoth(a, b int) {
	f.Cut(a, b)
	f.Cut(b, a)
}

// RestoreLink restores the direction from -> to.
func (f *Faults) RestoreLink(from, to int) {
	if f.valid(from, to) {
		f.down[from*f.n+to] = false
	}
}

// Isolate cuts every link into and out of id.
func (f *Faults) Isolate(id int) {
	if id < 0 || id >= f.n {
		return
	}
	for j := range f.n {
		if j == id {
			continue
		}
		f.Cut(id, j)
		f.Cut(j, id)
	}
}

// Partition cuts every link between groups a and b in both directions. Links
// inside either group stay as they were.
func (f *Faults) Partition(a, b []int) {
	for _, x := range a {
		for _, y := range b {
			f.CutBoth(x, y)
		}
	}
}

// Split splits 0..groups-1 nodes into the first n1 and the rest,
// cutting every link between the two groups. It is a convenience for
// scenarios that want a contiguous split.
func (f *Faults) Split(n1 int) {
	if n1 > f.n {
		n1 = f.n
	}
	if n1 < 0 {
		n1 = 0
	}
	a := make([]int, 0, n1)
	b := make([]int, 0, f.n-n1)
	for i := range n1 {
		a = append(a, i)
	}
	for i := n1; i < f.n; i++ {
		b = append(b, i)
	}
	f.Partition(a, b)
}

// Heal restores every link.
func (f *Faults) Heal() {
	for i := range f.down {
		f.down[i] = false
	}
}

// LinkUp reports whether messages from -> to are currently delivered.
// Self-links are always up.
func (f *Faults) LinkUp(from, to int) bool {
	if !f.valid(from, to) {
		return from == to
	}
	return !f.down[from*f.n+to]
}

// Partitioned is the NetworkConfig.Partitioned callback.
func (f *Faults) Partitioned(from, to int) bool {
	return !f.LinkUp(from, to)
}
