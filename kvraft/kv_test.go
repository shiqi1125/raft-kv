package kvraft

import (
	"fmt"
	"math/rand"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/shiqi1125/raft-kv/internal/rpc"
	"github.com/shiqi1125/raft-kv/internal/simnet"
	"github.com/shiqi1125/raft-kv/raft"
)

type kvCluster struct {
	t          *testing.T
	n          int
	net        *simnet.Network
	mu         sync.Mutex
	servers    []*KVServer
	persisters []*raft.MemPersister
	maxState   int
	clients    int
}

func sname(i int) string { return fmt.Sprintf("kv%d", i) }

func newKVCluster(t *testing.T, n int, reliable bool, maxState int) *kvCluster {
	c := &kvCluster{t: t, n: n, net: simnet.New(time.Now().UnixNano()), maxState: maxState,
		servers: make([]*KVServer, n), persisters: make([]*raft.MemPersister, n)}
	c.net.SetReliable(reliable)
	for i := 0; i < n; i++ {
		c.persisters[i] = raft.NewMemPersister()
		c.start(i)
	}
	return c
}

func (c *kvCluster) start(i int) {
	c.crash(i)
	c.persisters[i] = c.persisters[i].Copy()
	ends := make([]rpc.ClientEnd, c.n)
	for j := range ends {
		ends[j] = c.net.MakeEnd(sname(i), sname(j))
	}
	kv := StartKVServer(ends, i, c.persisters[i], c.maxState)
	srv := rpc.NewServer()
	kv.Register(srv)
	c.mu.Lock()
	c.servers[i] = kv
	c.mu.Unlock()
	c.net.AddServer(sname(i), srv)
}

func (c *kvCluster) crash(i int) {
	c.net.Crash(sname(i))
	c.mu.Lock()
	kv := c.servers[i]
	c.servers[i] = nil
	c.mu.Unlock()
	if kv != nil {
		kv.Kill()
	}
}

func (c *kvCluster) clerk() *Clerk {
	c.mu.Lock()
	c.clients++
	id := fmt.Sprintf("client%d", c.clients)
	c.mu.Unlock()
	ends := make([]rpc.ClientEnd, c.n)
	for j := range ends {
		ends[j] = c.net.MakeEnd(id, sname(j))
	}
	return MakeClerk(ends)
}

func (c *kvCluster) cleanup() {
	for i := 0; i < c.n; i++ {
		c.crash(i)
	}
}

func TestBasicPutGet(t *testing.T) {
	c := newKVCluster(t, 3, true, -1)
	defer c.cleanup()
	ck := c.clerk()
	ck.Put("a", "1")
	ck.Append("a", "2")
	if v := ck.Get("a"); v != "12" {
		t.Fatalf("got %q, want %q", v, "12")
	}
	if v := ck.Get("missing"); v != "" {
		t.Fatalf("missing key returned %q", v)
	}
}

// checkAppends verifies that each client's appends show up exactly once and in order.
func checkAppends(t *testing.T, value string, client, count int) {
	last := -1
	for j := 0; j < count; j++ {
		tag := fmt.Sprintf("x %d %d y", client, j)
		off := strings.Index(value, tag)
		if off < 0 {
			t.Fatalf("client %d append %d missing", client, j)
		}
		if strings.LastIndex(value, tag) != off {
			t.Fatalf("client %d append %d applied twice", client, j)
		}
		if off <= last {
			t.Fatalf("client %d append %d out of order", client, j)
		}
		last = off
	}
}

func runFaultRounds(t *testing.T, c *kvCluster, rounds, nClients int, crashes, partitions bool) {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	counts := make([]int, nClients)
	for r := 0; r < rounds; r++ {
		stop := make(chan struct{})
		var wg sync.WaitGroup
		for cli := 0; cli < nClients; cli++ {
			wg.Add(1)
			go func(cli int) {
				defer wg.Done()
				ck := c.clerk()
				key := fmt.Sprintf("k%d", cli)
				for {
					select {
					case <-stop:
						return
					default:
					}
					ck.Append(key, fmt.Sprintf("x %d %d y", cli, counts[cli]))
					counts[cli]++
				}
			}(cli)
		}

		if partitions {
			perm := rng.Perm(c.n)
			var minority []string
			for _, p := range perm[:c.n/2] {
				minority = append(minority, sname(p))
			}
			c.net.Partition(minority)
		}
		time.Sleep(time.Duration(800+rng.Intn(700)) * time.Millisecond)
		c.net.Heal()
		if crashes {
			for i := 0; i < c.n; i++ {
				c.crash(i)
			}
			time.Sleep(100 * time.Millisecond)
			for i := 0; i < c.n; i++ {
				c.start(i)
			}
		}
		close(stop)
		wg.Wait()
	}

	ck := c.clerk()
	for cli := 0; cli < nClients; cli++ {
		checkAppends(t, ck.Get(fmt.Sprintf("k%d", cli)), cli, counts[cli])
	}
}

func TestConcurrentClientsUnreliable(t *testing.T) {
	c := newKVCluster(t, 5, false, -1)
	defer c.cleanup()
	runFaultRounds(t, c, 3, 5, false, false)
}

func TestPartitionsAndCrashesWithSnapshots(t *testing.T) {
	if testing.Short() {
		t.Skip("long test")
	}
	c := newKVCluster(t, 5, false, 2000)
	defer c.cleanup()
	runFaultRounds(t, c, 5, 5, true, true)
	for i, p := range c.persisters {
		if size := p.RaftStateSize(); size > 8*2000 {
			t.Fatalf("server %d raft state is %d bytes, snapshots are not trimming the log", i, size)
		}
	}
}
