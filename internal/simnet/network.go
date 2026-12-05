// Package simnet is an in-process network for tests. It can drop, delay and reorder
// messages, partition servers into groups, and crash or restart servers, so Raft and
// the KV layers can be exercised under the failures they are meant to survive.
package simnet

import (
	"bytes"
	"encoding/gob"
	"math/rand"
	"reflect"
	"sync"
	"sync/atomic"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
)

type Network struct {
	mu        sync.Mutex
	rng       *rand.Rand
	servers   map[string]*rpc.Server
	group     map[string]int // partition group per server; calls across groups fail
	reliable  bool
	longDelay bool // occasionally hold replies for a long time, which reorders them
	dropRate  float64
	calls     atomic.Int64
	bytes     atomic.Int64
}

func New(seed int64) *Network {
	return &Network{
		rng:      rand.New(rand.NewSource(seed)),
		servers:  make(map[string]*rpc.Server),
		group:    make(map[string]int),
		reliable: true,
		dropRate: 0.1,
	}
}

// AddServer attaches (or reattaches after a crash) a server under a name.
func (n *Network) AddServer(name string, s *rpc.Server) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.servers[name] = s
	if _, ok := n.group[name]; !ok {
		n.group[name] = 0
	}
}

// Crash removes a server. In-flight calls to it fail and new ones fail fast.
func (n *Network) Crash(name string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.servers, name)
}

func (n *Network) SetReliable(r bool) {
	n.mu.Lock()
	n.reliable = r
	n.mu.Unlock()
}

func (n *Network) SetLongDelays(on bool) {
	n.mu.Lock()
	n.longDelay = on
	n.mu.Unlock()
}

// Partition splits servers into groups. Servers not listed keep group 0.
func (n *Network) Partition(groups ...[]string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	for name := range n.group {
		n.group[name] = 0
	}
	for i, g := range groups {
		for _, name := range g {
			n.group[name] = i + 1
		}
	}
}

func (n *Network) Heal() { n.Partition() }

func (n *Network) Calls() int64 { return n.calls.Load() }
func (n *Network) Bytes() int64 { return n.bytes.Load() }

// MakeEnd returns a client end that sends from one server to another. Ends from the
// outside world (clients) use a from name that is never partitioned.
func (n *Network) MakeEnd(from, to string) rpc.ClientEnd {
	return &end{net: n, from: from, to: to}
}

type end struct {
	net      *Network
	from, to string
}

func (n *Network) roll(p float64) bool {
	n.mu.Lock()
	defer n.mu.Unlock()
	return n.rng.Float64() < p
}

func (n *Network) randMs(lo, hi int) time.Duration {
	n.mu.Lock()
	defer n.mu.Unlock()
	return time.Duration(lo+n.rng.Intn(hi-lo+1)) * time.Millisecond
}

func (n *Network) route(from, to string) (*rpc.Server, bool, bool, bool) {
	n.mu.Lock()
	defer n.mu.Unlock()
	srv, up := n.servers[to]
	fromGroup, fromKnown := n.group[from]
	sameSide := !fromKnown || fromGroup == n.group[to]
	return srv, up && sameSide, n.reliable, n.longDelay
}

func (e *end) Call(method string, args any, reply any) bool {
	n := e.net
	n.calls.Add(1)
	srv, ok, reliable, longDelay := n.route(e.from, e.to)

	if !reliable {
		time.Sleep(n.randMs(0, 27))
		if n.roll(n.dropRate) {
			return false
		}
	}
	if !ok {
		// Simulate a timeout rather than an instant failure.
		time.Sleep(n.randMs(10, 100))
		return false
	}
	h, found := srv.Lookup(method)
	if !found {
		return false
	}

	argsCopy := h.NewArgs()
	if err := deepCopy(args, argsCopy, &n.bytes); err != nil {
		return false
	}
	replyTmp := h.NewReply()

	done := make(chan struct{})
	go func() {
		h.Fn(argsCopy, replyTmp)
		close(done)
	}()

	// Notice the server going away while the handler runs.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for waiting := true; waiting; {
		select {
		case <-done:
			waiting = false
		case <-ticker.C:
			if _, stillUp, _, _ := n.route(e.from, e.to); !stillUp {
				return false
			}
		}
	}

	if _, stillUp, _, _ := n.route(e.from, e.to); !stillUp {
		return false
	}
	if !reliable && n.roll(n.dropRate) {
		return false
	}
	if longDelay && n.roll(0.25) {
		time.Sleep(n.randMs(200, 2200))
	}
	return deepCopy(replyTmp, reply, &n.bytes) == nil
}

// deepCopy round-trips through gob so caller and handler never share memory, the same
// way a real network would serialize them.
func deepCopy(src, dst any, counter *atomic.Int64) error {
	var buf bytes.Buffer
	if err := gob.NewEncoder(&buf).Encode(src); err != nil {
		return err
	}
	counter.Add(int64(buf.Len()))
	if reflect.ValueOf(dst).Kind() != reflect.Pointer {
		panic("simnet: destination must be a pointer")
	}
	return gob.NewDecoder(&buf).Decode(dst)
}
