package raft

import (
	"fmt"
	"sync"
	"testing"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/internal/simnet"
)

// cluster wires n Raft peers onto a simulated network and records every command each
// peer applies, so tests can check that all peers agree on the committed log.
type cluster struct {
	t          *testing.T
	n          int
	net        *simnet.Network
	rafts      []*Raft
	persisters []*MemPersister
	mu         sync.Mutex
	logs       []map[int]any
	applyErr   []string
	up         []bool
}

func name(i int) string { return fmt.Sprintf("s%d", i) }

func newCluster(t *testing.T, n int, reliable bool) *cluster {
	c := &cluster{
		t:          t,
		n:          n,
		net:        simnet.New(time.Now().UnixNano()),
		rafts:      make([]*Raft, n),
		persisters: make([]*MemPersister, n),
		logs:       make([]map[int]any, n),
		up:         make([]bool, n),
	}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.persisters[i] = NewMemPersister()
		c.start(i)
	}
	return c
}

func (c *cluster) start(i int) {
	c.crash(i)
	c.persisters[i] = c.persisters[i].Copy()
	peers := make([]rpc.ClientEnd, c.n)
	for j := 0; j < c.n; j++ {
		peers[j] = c.net.MakeEnd(name(i), name(j))
	}
	applyCh := make(chan ApplyMsg)
	rf := Make(peers, i, c.persisters[i], applyCh)
	srv := rpc.NewServer()
	rf.Register(srv)

	c.mu.Lock()
	c.rafts[i] = rf
	c.logs[i] = map[int]any{}
	c.up[i] = true
	c.mu.Unlock()
	c.net.AddServer(name(i), srv)

	go c.applier(i, applyCh)
}

func (c *cluster) crash(i int) {
	c.net.Crash(name(i))
	c.mu.Lock()
	rf := c.rafts[i]
	c.rafts[i] = nil
	c.up[i] = false
	c.mu.Unlock()
	if rf != nil {
		rf.Kill()
	}
}

func (c *cluster) applier(i int, ch chan ApplyMsg) {
	for m := range ch {
		if !m.CommandValid {
			continue
		}
		c.mu.Lock()
		for j, log := range c.logs {
			if v, ok := log[m.CommandIndex]; ok && v != m.Command {
				c.applyErr = append(c.applyErr,
					fmt.Sprintf("peer %d applied %v at %d but peer %d applied %v", i, m.Command, m.CommandIndex, j, v))
			}
		}
		if _, prev := c.logs[i][m.CommandIndex-1]; m.CommandIndex > 1 && !prev {
			c.applyErr = append(c.applyErr, fmt.Sprintf("peer %d applied %d out of order", i, m.CommandIndex))
		}
		c.logs[i][m.CommandIndex] = m.Command
		c.mu.Unlock()
	}
}

func (c *cluster) checkLeader() int {
	for iter := 0; iter < 10; iter++ {
		time.Sleep(time.Duration(450+iter*50) * time.Millisecond)
		leaders := map[int][]int{}
		for i, rf := range c.snapshot() {
			if rf == nil {
				continue
			}
			if term, ok := rf.GetState(); ok {
				leaders[term] = append(leaders[term], i)
			}
		}
		last := -1
		for term, ls := range leaders {
			if len(ls) > 1 {
				c.t.Fatalf("term %d has %d leaders", term, len(ls))
			}
			if term > last {
				last = term
			}
		}
		if last != -1 {
			return leaders[last][0]
		}
	}
	c.t.Fatal("no leader elected")
	return -1
}

func (c *cluster) snapshot() []*Raft {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]*Raft(nil), c.rafts...)
}

// nCommitted reports how many peers applied index and what they applied.
func (c *cluster) nCommitted(index int) (int, any) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if len(c.applyErr) > 0 {
		c.t.Fatal(c.applyErr[0])
	}
	count := 0
	var cmd any
	for _, log := range c.logs {
		if v, ok := log[index]; ok {
			count++
			cmd = v
		}
	}
	return count, cmd
}

// one submits cmd to whichever peer is leader and waits until expected peers apply it.
func (c *cluster) one(cmd any, expected int, retry bool) int {
	deadline := time.Now().Add(10 * time.Second)
	starts := 0
	for time.Now().Before(deadline) {
		index := -1
		for k := 0; k < c.n; k++ {
			starts = (starts + 1) % c.n
			rf := c.snapshot()[starts]
			if rf == nil {
				continue
			}
			if i, _, ok := rf.Start(cmd); ok {
				index = i
				break
			}
		}
		if index != -1 {
			wait := time.Now().Add(2 * time.Second)
			for time.Now().Before(wait) {
				if nd, got := c.nCommitted(index); nd >= expected && got == cmd {
					return index
				}
				time.Sleep(20 * time.Millisecond)
			}
			if !retry {
				c.t.Fatalf("one(%v) failed to reach agreement", cmd)
			}
		} else {
			time.Sleep(50 * time.Millisecond)
		}
	}
	c.t.Fatalf("one(%v) timed out", cmd)
	return -1
}

func (c *cluster) cleanup() {
	for i := 0; i < c.n; i++ {
		c.crash(i)
	}
}
